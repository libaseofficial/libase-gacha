// Local integration tests: real PostgreSQL SQL in PGlite; no production database,
// Shopify request, points mutation, or real email delivery is used.
import { test, before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import express from 'express';
import basicAuth from 'express-basic-auth';
import { PGlite } from '@electric-sql/pglite';
import { createPhotoModeration, initializePhotoSchema, hashPhotoToken } from './moderation.mjs';
import { createPhotoAdminOriginGuard, registerReviewPhotoRoutes } from './routes.mjs';
import { loadPhotoMailConfig, createPhotoMailer } from './mail.mjs';
import { normalizeReviewPhotoImageUrl, REVIEW_PHOTO_CDN_PREFIX } from './images.mjs';

const SHOP = 's62nix-7r.myshopify.com';
const ORIGIN = 'https://libase-gacha.onrender.com';
const IMAGE = `${REVIEW_PHOTO_CDN_PREFIX}review-photo.jpg`;
const IMAGE2 = `${REVIEW_PHOTO_CDN_PREFIX}review-photo-2.jpg`;
const quiet = { log() {}, warn() {}, error() {} };
let db, pool, service, server, origin, normalizeImage, sent = [], mailBehavior;

// PGlite exposes one embedded PostgreSQL session. Serialize pooled transactions
// so unrelated queries cannot accidentally run inside another request's BEGIN.
// This exercises actual SQL, constraints, rollback and async request interleavings,
// but is not a substitute for a multi-connection PostgreSQL load test.
function pgPool(database) {
  let tail = Promise.resolve();
  async function acquire() {
    const previous = tail;
    let release;
    tail = new Promise(resolve => { release = resolve; });
    await previous;
    return release;
  }
  async function query(sql, params) {
    const result = params?.length ? await database.query(sql, params) : (await database.exec(sql)).at(-1);
    return { ...result, rowCount: result?.affectedRows || 0 };
  }
  return {
    async connect() {
      const unlock = await acquire();
      let released = false;
      return { query, release() { if (!released) { released = true; unlock(); } } };
    },
    async query(sql, params) {
      const unlock = await acquire();
      try { return await query(sql, params); } finally { unlock(); }
    }
  };
}

function makeService(options = {}) {
  return createPhotoModeration({
    pool, shop: SHOP, normalizePermanentImageUrl: normalizeImage,
    env: { REVIEW_MAIL_FROM: 'LIBASE <reviews@example.test>', RESEND_API_KEY: 'local-test-key' },
    mailer: async (message, id) => {
      sent.push({ message, id });
      if (mailBehavior) return mailBehavior(message, id);
      return { id: `mock-mail-${id}` };
    },
    autoMigrate: false, logger: quiet, ...options
  });
}

before(async () => {
  db = new PGlite();
  pool = pgPool(db);
  await pool.query(`
    CREATE TABLE reviews (
      id SERIAL PRIMARY KEY, customer_id TEXT NOT NULL, shop_domain TEXT NOT NULL,
      product_id TEXT NOT NULL, product_name TEXT, author_name TEXT, email TEXT,
      rating INTEGER, title TEXT, body TEXT, image_url TEXT, status TEXT,
      reply TEXT, replied_at TIMESTAMPTZ, purchase_id BIGINT,
      created_at TIMESTAMPTZ DEFAULT NOW(), updated_at TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE TABLE review_purchases (
      id BIGSERIAL PRIMARY KEY, customer_id TEXT, shop_domain TEXT, order_id TEXT,
      order_name TEXT, product_id TEXT, product_name TEXT, image_url TEXT, purchased_at TIMESTAMPTZ DEFAULT NOW(),
      reviewed_at TIMESTAMPTZ, cancelled_at TIMESTAMPTZ, review_id INTEGER REFERENCES reviews(id) ON DELETE SET NULL,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE UNIQUE INDEX reviews_purchase_id_unique ON reviews(purchase_id) WHERE purchase_id IS NOT NULL;
    CREATE TABLE customer_points (
      customer_id TEXT, shop_domain TEXT, email TEXT, points INTEGER DEFAULT 0, total_earned INTEGER DEFAULT 0,
      updated_at TIMESTAMPTZ DEFAULT NOW(), PRIMARY KEY(customer_id, shop_domain)
    );
    CREATE TABLE customer_products (customer_id TEXT, shop_domain TEXT, product_id TEXT, product_name TEXT, image_url TEXT);
    CREATE TABLE point_logs (
      id BIGSERIAL PRIMARY KEY, customer_id TEXT, shop_domain TEXT, points_change INTEGER, type TEXT, reason TEXT
    );
  `);
  await initializePhotoSchema(pool);
  const source = await readFile(new URL('../server.js', import.meta.url), 'utf8');
  const normalizeCode = source.slice(source.indexOf('function isTemporaryShopifyUploadUrl'), source.indexOf('async function shopifyFilesGraphql'));
  normalizeImage = vm.runInNewContext(`${normalizeCode}\nnormalizePermanentImageUrl;`, {
    URL, TEMPORARY_SHOPIFY_UPLOAD_HOST: 'shopify-staged-uploads.storage.googleapis.com'
  });
  service = makeService();
  const app = express();
  app.use(express.json());
  const adminAuth = basicAuth({ users: { admin: 'test-only-password' }, challenge: true });
  const guard = createPhotoAdminOriginGuard();
  registerReviewPhotoRoutes(app, { service, adminAuth, originGuard: guard });
  // Execute the actual production route definitions, not a second implementation.
  const reviewRoutes = source.slice(source.indexOf('// レビューAPI\n'), source.indexOf('// Webhook\n'));
  vm.runInNewContext(reviewRoutes, {
    app, pool, reviewPhotos: service, adminAuth, reviewPhotoAdminOrigin: guard,
    SHOPIFY_SHOP: SHOP, normalizePermanentImageUrl: normalizeImage, console: quiet,
    normalizeReviewPhotoImageUrl
  });
  const myOrdersRoute = source.slice(source.indexOf("app.get('/my-orders'"), source.indexOf('// 公開用景品一覧'));
  vm.runInNewContext(myOrdersRoute, { app, pool, SHOPIFY_SHOP: SHOP, console: quiet });
  server = app.listen(0, '127.0.0.1');
  await new Promise(resolve => server.once('listening', resolve));
  origin = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
  await new Promise(resolve => server.close(resolve));
  await db.close();
});

beforeEach(async () => {
  sent = []; mailBehavior = null;
  await pool.query(`TRUNCATE reviews, review_purchases, customer_points, customer_products, point_logs RESTART IDENTITY CASCADE;`);
  await pool.query(
    `INSERT INTO customer_points(customer_id, shop_domain, email, points, total_earned)
     VALUES ('101', $1, 'verified@example.test', 100, 100), ('202', $1, 'other@example.test', 10, 10)`, [SHOP]
  );
  await pool.query(
    `INSERT INTO review_purchases(customer_id, shop_domain, order_id, order_name, product_id, product_name)
     VALUES ('101', $1, 'order-1', '#1001', 'cross', 'Cross Necklace'),
            ('101', $1, 'order-2', '#1002', 'pebble', 'Organic Pebble')`, [SHOP]
  );
});

async function request(path, { method = 'GET', body, token, admin = false, requestOrigin = ORIGIN } = {}) {
  const headers = {};
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  if (token) headers.Authorization = `Bearer ${token}`;
  if (admin) headers.Authorization = `Basic ${Buffer.from('admin:test-only-password').toString('base64')}`;
  if (requestOrigin !== null) headers.Origin = requestOrigin;
  const response = await fetch(origin + path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: response.status, data: await response.json(), headers: response.headers };
}

async function submit(overrides = {}) {
  return request('/reviews', { method: 'POST', body: {
    customerId: '101', purchaseId: 1, productId: 'cross', productName: 'untrusted product name',
    authorName: 'test customer', email: 'untrusted@example.test', rating: 1,
    title: '使った感想', body: '実際のレビュー', imageUrl: IMAGE, ...overrides
  } });
}

async function points() {
  return (await pool.query("SELECT points FROM customer_points WHERE customer_id = '101' AND shop_domain = $1", [SHOP])).rows[0].points;
}

async function editReview(id, overrides = {}, method = 'POST') {
  const path = `/admin/api/reviews/${id}${method === 'POST' ? '/edit' : ''}`;
  return request(path, { method, admin: true, body: {
    productId: 'cross', productName: 'Cross Necklace', authorName: 'test customer',
    email: 'verified@example.test', rating: 1, title: '使った感想', body: '実際のレビュー',
    imageUrl: IMAGE, status: 'published', ...overrides
  } });
}

test('new photo is pending with 0pt, verified purchase/email and a hash-only capability; bad token reveals no personal data', async () => {
  const response = await submit();
  assert.equal(response.status, 200);
  assert.equal(response.data.points, 0);
  assert.equal(response.data.pendingPoints, 1000);
  assert.equal(response.data.photoStatus, 'pending');
  assert.equal(response.data.photoRevision, 1);
  assert.match(response.data.photoAccessToken, /^[A-Za-z0-9_-]{43}$/);
  assert.equal(await points(), 100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 0);
  const row = (await pool.query('SELECT r.*, m.* FROM reviews r JOIN review_photo_moderation m ON m.review_id=r.id')).rows[0];
  assert.equal(row.access_token_hash, hashPhotoToken(response.data.photoAccessToken));
  assert.equal(row.email, 'verified@example.test');
  assert.equal(row.product_name, 'Cross Necklace');
  assert.equal(JSON.stringify(row).includes(response.data.photoAccessToken), false);
  const denied = await request('/review-photos/1');
  assert.equal(denied.status, 401);
  const read = await request('/review-photos/1', { token: response.data.photoAccessToken });
  assert.equal(read.data.review.photo_status, 'pending');
  assert.equal(read.headers.get('cache-control'), 'no-store');
  assert.deepEqual(Object.keys(read.data.review).sort(), ['id','product_name','image_url','photo_status','photo_revision','photo_rejection_reason','photo_awarded_points','pending_points'].sort());
});

test('fake, mismatched, cancelled and duplicate purchases cannot obtain photo rewards', async () => {
  assert.equal((await submit({ customerId: '202', purchaseId: null })).status, 403);
  assert.equal((await submit({ productId: 'not-cross' })).status, 400);
  assert.equal((await submit({ customerId: '202' })).status, 409);
  await pool.query('UPDATE review_purchases SET cancelled_at=NOW() WHERE id=1');
  assert.equal((await submit({ purchaseId: null })).status, 403);
  await pool.query('UPDATE review_purchases SET cancelled_at=NULL WHERE id=1');
  assert.equal((await submit()).data.points, 0);
  assert.equal((await submit()).status, 409);
  assert.equal(await points(), 100);
});

test('new and replacement photos require this store Files CDN, rejecting external URLs, ports, userinfo and path tricks', async () => {
  const invalid = [
    'https://attacker.example/photo.jpg',
    'https://cdn.shopify.com/s/files/1/0000/0000/0000/files/photo.jpg',
    IMAGE.replace('cdn.shopify.com','cdn.shopify.com.attacker.example'),
    IMAGE.replace('cdn.shopify.com','username:password@cdn.shopify.com'),
    IMAGE.replace('cdn.shopify.com','cdn.shopify.com:444'),
    IMAGE.replace('cdn.shopify.com','cdn.shopify.com:443'),
    `${REVIEW_PHOTO_CDN_PREFIX}%2e%2e%2fphoto.jpg`,
    `${REVIEW_PHOTO_CDN_PREFIX}%252fphoto.jpg`,
    REVIEW_PHOTO_CDN_PREFIX
  ];
  for (const imageUrl of invalid) assert.equal((await submit({imageUrl})).status,400,imageUrl);
  const valid=(await submit({imageUrl:`${IMAGE}?v=20261128`})).data;
  assert.equal(valid.photoStatus,'pending');
  await service.reject(valid.reviewId,{revision:1,reason:'対象商品を確認できる写真をお願いします。'});
  for (const imageUrl of invalid) {
    await assert.rejects(service.resubmit(valid.reviewId,valid.photoAccessToken,{imageUrl,revision:1}),{status:400});
  }
  assert.equal((await service.get(valid.reviewId,valid.photoAccessToken)).review.image_url,`${IMAGE}?v=20261128`);
  assert.equal(await points(),100);
});

test('text-only review still earns 500pt and gets no photo-moderation record', async () => {
  const response = await submit({ imageUrl: null });
  assert.equal(response.data.points, 500);
  assert.equal(await points(), 600);
  assert.equal((await pool.query('SELECT count(*)::int n FROM review_photo_moderation')).rows[0].n, 0);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 1);
});

test('one-star review can be approved; duplicate/concurrent approvals award once and do not change text publication', async () => {
  const photo = (await submit()).data;
  const actions = await Promise.all([
    request(`/admin/api/reviews/${photo.reviewId}/photo-approve`, { method:'POST', body:{revision:1}, admin:true }),
    request(`/admin/api/reviews/${photo.reviewId}/photo-approve`, { method:'POST', body:{revision:1}, admin:true })
  ]);
  assert.deepEqual(actions.map(x => x.data.points).sort((a,b) => a-b), [0, 1000]);
  assert.equal(await points(), 1100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 1);
  assert.equal((await pool.query('SELECT status FROM reviews WHERE id=1')).rows[0].status, 'hidden');
  assert.equal((await request('/review-photos/1/resubmit', { method:'POST', token:photo.photoAccessToken, body:{revision:1,imageUrl:IMAGE2} })).status, 409);
});

test('historical rows are not backfilled or re-awarded; repeated migration preserves the new pending state', async () => {
  await pool.query("INSERT INTO reviews(customer_id,shop_domain,product_id,product_name,rating,body,image_url,status) VALUES('101',$1,'legacy','Legacy',5,'old',$2,'published')", [SHOP, IMAGE]);
  await initializePhotoSchema(pool);
  assert.equal((await pool.query('SELECT count(*)::int n FROM review_photo_moderation')).rows[0].n, 0);
  const old = await request('/admin/api/reviews/1/photo-approve', { method:'POST',body:{revision:1},admin:true });
  assert.equal(old.status, 404);
  const photo = (await submit()).data;
  await initializePhotoSchema(pool);
  assert.equal((await service.get(photo.reviewId,photo.photoAccessToken)).review.photo_status,'pending');
  assert.equal(await points(),100);
});

test('public APIs hide pending/rejected photos while keeping text, rating, count and legacy photos', async () => {
  await submit();
  await pool.query("UPDATE reviews SET status='published' WHERE id=1");
  await pool.query("INSERT INTO reviews(customer_id,shop_domain,product_id,product_name,rating,body,image_url,status) VALUES('202',$1,'cross','Cross',5,'legacy',$2,'published')", [SHOP,IMAGE2]);
  const listed = await request('/reviews?productId=cross');
  assert.equal(listed.data.reviews.length,2);
  assert.equal(listed.data.reviews.find(r=>r.body==='実際のレビュー').image_url,null);
  assert.equal(listed.data.reviews.find(r=>r.body==='legacy').image_url,IMAGE2);
  const latest = await request('/latest-reviews');
  assert.equal(latest.data.summary.count,2);
  assert.equal(latest.data.summary.avg,3);
  assert.equal(latest.data.reviews.find(r=>r.body==='実際のレビュー').image_url,null);
  await service.reject(1,{revision:1,reason:'対象商品を確認できません。'});
  assert.equal((await request('/reviews?productId=cross')).data.reviews.find(r=>r.body==='実際のレビュー').image_url,null);
});

test('missing mail config keeps the reason and unsent outbox with 0pt; later configured retry uses trusted recipient', async () => {
  const photo = (await submit()).data;
  const noMail = makeService({ env:{} });
  const rejected = await noMail.reject(photo.reviewId,{revision:1,reason:'対象の商品が写真に写っていません。'});
  assert.equal(rejected.emailStatus,'pending');
  assert.equal(sent.length,0);
  assert.equal(await points(),100);
  const outbox = (await pool.query('SELECT * FROM review_photo_email_outbox')).rows[0];
  assert.equal(outbox.status,'pending');
  assert.equal(outbox.reason,'対象の商品が写真に写っていません。');
  assert.equal((await service.retryEmail(photo.reviewId,{revision:1})).emailStatus,'sent');
  assert.equal(sent[0].message.to,'verified@example.test');
  assert.match(sent[0].message.text,/0ポイント/);
  assert.match(sent[0].message.text,/1,000ポイント/);
  const admin = await request('/admin/api/reviews',{admin:true});
  assert.equal(admin.data[0].photo_email_status,'sent');
  assert.equal(Object.keys(admin.data[0]).some(key=>/token|seed|secret/.test(key)),false);
});

test('failed/ambiguous email is retryable with the same link; sender credentials do not enter the database', async () => {
  const photo=(await submit()).data;
  mailBehavior=async()=>{const error=new Error('not for customer output');error.code='ETIMEDOUT';throw error;};
  assert.equal((await service.reject(photo.reviewId,{revision:1,reason:'写真が暗いため商品を確認できません。'})).emailStatus,'failed');
  const first = sent[0].message.text;
  mailBehavior=null;
  assert.equal((await service.retryEmail(photo.reviewId,{revision:1})).emailStatus,'sent');
  assert.equal(sent[1].message.text,first);
  const persisted=JSON.stringify((await pool.query('SELECT * FROM review_photo_email_outbox')).rows);
  const token=new URL(first.split('\n').find(line=>line.startsWith(ORIGIN))).hash.split('token=')[1];
  assert.equal(persisted.includes(token),false);
  assert.equal(persisted.includes('local-test-key'),false);
  assert.equal((await service.get(photo.reviewId,token)).review.photo_status,'rejected');
});

test('resubmission updates the same review, old revision/old email writes fail, and only the latest photo is awarded', async () => {
  const photo=(await submit()).data;
  await service.reject(photo.reviewId,{revision:1,reason:'対象商品を大きく写してください。'});
  const emailLink=sent[0].message.text.split('\n').find(line=>line.startsWith(ORIGIN));
  const emailAccess=new URLSearchParams(new URL(emailLink).hash.slice(1)).get('token');
  const resubmitted=await service.resubmit(photo.reviewId,emailAccess,{imageUrl:IMAGE2,revision:1});
  assert.equal(resubmitted.photoRevision,2);
  assert.equal((await pool.query('SELECT count(*)::int n FROM reviews')).rows[0].n,1);
  assert.equal((await service.get(photo.reviewId,emailAccess)).review.photo_status,'pending');
  await assert.rejects(service.approve(photo.reviewId,{revision:1}),{status:409});
  await assert.rejects(service.resubmit(photo.reviewId,emailAccess,{imageUrl:IMAGE,revision:2}),{status:409});
  await service.reject(photo.reviewId,{revision:2,reason:'刻印の対象商品を確認できる写真をお願いします。'});
  await assert.rejects(service.resubmit(photo.reviewId,emailAccess,{imageUrl:IMAGE,revision:2}),{status:409});
  // Initial capability stays valid through all revisions.
  await service.resubmit(photo.reviewId,photo.photoAccessToken,{imageUrl:IMAGE,revision:2});
  await service.approve(photo.reviewId,{revision:3});
  assert.equal(await points(),1100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n,1);
});

test('resubmit racing with stale approval cannot approve the replacement photo', async () => {
  const photo=(await submit()).data;
  await service.reject(photo.reviewId,{revision:1,reason:'対象商品が違います。'});
  const results=await Promise.allSettled([
    service.resubmit(photo.reviewId,photo.photoAccessToken,{imageUrl:IMAGE2,revision:1}),
    service.approve(photo.reviewId,{revision:1})
  ]);
  assert.equal(results[0].status,'fulfilled');
  assert.equal(results[1].status,'rejected');
  assert.equal(results[1].reason.status,409);
  assert.equal((await service.get(photo.reviewId,photo.photoAccessToken)).review.photo_status,'pending');
  assert.equal(await points(),100);
});

test('completion of an in-flight old email cannot overwrite the new pending revision', async () => {
  const photo=(await submit()).data;
  let releaseMail, started;
  const gate=new Promise(resolve=>{releaseMail=resolve;});
  const isStarted=new Promise(resolve=>{started=resolve;});
  mailBehavior=async()=>{started();await gate;return{id:'mock-delayed'};};
  const rejecting=service.reject(photo.reviewId,{revision:1,reason:'対象商品が違います。'});
  await isStarted;
  await service.resubmit(photo.reviewId,photo.photoAccessToken,{imageUrl:IMAGE2,revision:1});
  releaseMail();
  await rejecting;
  const row=(await pool.query('SELECT photo_status,photo_revision,photo_email_status FROM review_photo_moderation WHERE review_id=1')).rows[0];
  assert.deepEqual(row,{photo_status:'pending',photo_revision:2,photo_email_status:'not_required'});
  assert.equal((await pool.query('SELECT status FROM review_photo_email_outbox')).rows[0].status,'cancelled');
});

test('approval rollback leaves points and photo pending if the points log cannot be recorded', async () => {
  await submit();
  await pool.query(`CREATE FUNCTION test_fail_log() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test log failure'; END $$;
    CREATE TRIGGER test_fail_log BEFORE INSERT ON point_logs FOR EACH ROW EXECUTE FUNCTION test_fail_log();`);
  try {
    await assert.rejects(service.approve(1,{revision:1}));
    assert.equal(await points(),100);
    assert.equal((await pool.query('SELECT photo_status FROM review_photo_moderation WHERE review_id=1')).rows[0].photo_status,'pending');
  } finally { await pool.query('DROP TRIGGER test_fail_log ON point_logs; DROP FUNCTION test_fail_log();'); }
});

test('both admin edit routes allow listing corrections but reject photo replacement or removal', async () => {
  await submit();
  for (const method of ['PUT', 'POST']) {
    const correction = { productId: `corrected-${method.toLowerCase()}`, productName: '訂正した商品名', body: 'edited text' };
    for (const imageUrl of [IMAGE2, null]) {
      assert.equal((await editReview(1, { ...correction, imageUrl }, method)).status, 409);
    }
    const saved = await editReview(1, correction, method);
    assert.equal(saved.status, 200);
    assert.equal(saved.data.ok, true);
    const row = (await pool.query('SELECT product_id, product_handle, product_name, image_url, body FROM reviews WHERE id=1')).rows[0];
    assert.deepEqual(row, {
      product_id: 'cross', product_handle: correction.productId,
      product_name: correction.productName, image_url: IMAGE, body: 'edited text'
    });
  }
  assert.equal((await pool.query('SELECT photo_status FROM review_photo_moderation WHERE review_id=1')).rows[0].photo_status,'pending');
  assert.equal(await points(),100);
});

test('numeric purchase identity stays intact while corrected handles reach every listing and approval awards once', async () => {
  const originalProductId = '10019366273328';
  await pool.query('UPDATE review_purchases SET product_id=$1 WHERE id=1', [originalProductId]);
  const photo = (await submit({ productId: originalProductId })).data;
  const originalPurchase = (await pool.query('SELECT * FROM review_purchases WHERE id=1')).rows[0];
  const originalModeration = (await pool.query('SELECT * FROM review_photo_moderation WHERE review_id=$1', [photo.reviewId])).rows[0];

  const saved = await editReview(photo.reviewId, { productId: 'cross-necklace', productName: '訂正した Cross Necklace' });
  assert.equal(saved.status, 200);
  assert.equal(saved.data.ok, true);
  const review = (await pool.query('SELECT product_id, product_handle, product_name, purchase_id FROM reviews WHERE id=$1', [photo.reviewId])).rows[0];
  assert.equal(review.product_id, originalProductId);
  assert.equal(review.product_handle, 'cross-necklace');
  assert.equal(String(review.purchase_id), '1');
  assert.deepEqual((await pool.query('SELECT * FROM review_purchases WHERE id=1')).rows[0], originalPurchase);
  assert.deepEqual((await pool.query('SELECT * FROM review_photo_moderation WHERE review_id=$1', [photo.reviewId])).rows[0], originalModeration);
  assert.equal(await points(), 100);

  const admin = await request('/admin/api/reviews', { admin: true });
  assert.equal(admin.data[0].product_id, 'cross-necklace');
  assert.equal(admin.data[0].product_name, '訂正した Cross Necklace');
  const listed = await request('/reviews?productId=cross-necklace');
  assert.equal(listed.data.ok, true);
  assert.equal(listed.data.reviews.length, 1);
  assert.equal(listed.data.reviews[0].image_url, null);
  assert.equal((await request(`/reviews?productId=${originalProductId}`)).data.reviews.length, 0);
  assert.deepEqual((await request('/review-summary?productId=cross-necklace')).data, { ok: true, avg: 1, count: 1 });
  assert.equal((await request(`/review-summary?productId=${originalProductId}`)).data.count, 0);
  const latest = await request('/latest-reviews');
  assert.equal(latest.data.reviews[0].product_id, 'cross-necklace');
  assert.equal(latest.data.reviews[0].image_url, null);

  assert.equal((await service.approve(photo.reviewId, { revision: 1 })).points, 1000);
  assert.equal((await service.approve(photo.reviewId, { revision: 1 })).points, 0);
  assert.equal(await points(), 1100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 1);
  assert.equal((await request('/reviews?productId=cross-necklace')).data.reviews[0].image_url, IMAGE);
  assert.equal((await submit({ productId: originalProductId })).status, 409);
});

for (const state of ['approved', 'rejected']) {
  test(`${state} photo listing edits preserve moderation, points and resubmission capabilities`, async () => {
    const photo = (await submit()).data;
    if (state === 'approved') await service.approve(photo.reviewId, { revision: 1 });
    else await service.reject(photo.reviewId, { revision: 1, reason: '商品全体が写る写真をお願いします。' });
    const originalModeration = (await pool.query('SELECT * FROM review_photo_moderation WHERE review_id=$1', [photo.reviewId])).rows[0];
    const originalPoints = await points();
    const originalLogs = (await pool.query('SELECT * FROM point_logs ORDER BY id')).rows;
    const originalMailCount = sent.length;

    const saved = await editReview(photo.reviewId, { productId: 'corrected-cross', productName: '訂正した商品名' });
    assert.equal(saved.status, 200);
    assert.equal(saved.data.ok, true);
    assert.deepEqual((await pool.query('SELECT * FROM review_photo_moderation WHERE review_id=$1', [photo.reviewId])).rows[0], originalModeration);
    assert.equal(await points(), originalPoints);
    assert.deepEqual((await pool.query('SELECT * FROM point_logs ORDER BY id')).rows, originalLogs);
    assert.equal(sent.length, originalMailCount);
    for (const imageUrl of [IMAGE2, null]) {
      assert.equal((await editReview(photo.reviewId, { productId: 'corrected-cross', imageUrl })).status, 409);
    }
    const view = await service.get(photo.reviewId, photo.photoAccessToken);
    assert.equal(view.review.photo_status, state);
    assert.equal(view.review.photo_revision, 1);
    if (state === 'approved') {
      assert.equal((await service.approve(photo.reviewId, { revision: 1 })).points, 0);
    } else {
      const resubmitted = await service.resubmit(photo.reviewId, photo.photoAccessToken, { revision: 1, imageUrl: IMAGE2 });
      assert.equal(resubmitted.photoRevision, 2);
      assert.equal(resubmitted.points, 0);
      assert.equal((await service.approve(photo.reviewId, { revision: 2 })).points, 1000);
    }
    assert.equal(await points(), 1100);
    assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 1);
  });
}

test('editing a legacy photo listing cannot reopen the original product or issue another award', async () => {
  await pool.query('DELETE FROM review_purchases');
  await pool.query("INSERT INTO customer_products(customer_id,shop_domain,product_id,product_name) VALUES('101',$1,'cross','Cross Necklace')", [SHOP]);
  const before = await request('/my-orders?customerId=101');
  assert.equal(before.data.ok, true);
  assert.equal(before.data.products.length, 1);
  assert.equal(before.data.products[0].productId, 'cross');
  const photo = (await submit({ purchaseId: null })).data;
  await service.approve(photo.reviewId, { revision: 1 });
  assert.equal((await editReview(photo.reviewId, { productId: 'cross-necklace' })).data.ok, true);
  const review = (await pool.query('SELECT product_id, product_handle, purchase_id FROM reviews WHERE id=$1', [photo.reviewId])).rows[0];
  assert.deepEqual(review, { product_id: 'cross', product_handle: 'cross-necklace', purchase_id: null });
  assert.deepEqual((await request('/my-orders?customerId=101')).data, { ok: true, products: [] });
  assert.equal((await submit({ purchaseId: null })).status, 409);
  assert.equal((await request(`/admin/api/reviews/${photo.reviewId}/delete`, { method: 'POST', admin: true, body: {} })).status, 409);
  assert.equal(await points(), 1100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM point_logs')).rows[0].n, 1);
});

test('text-only reviews remain editable and clearing an override restores the original listing', async () => {
  const submitted = await submit({ imageUrl: null });
  assert.equal(submitted.data.points, 500);
  const saved = await editReview(submitted.data.reviewId, { productId: 'cross-necklace', productName: '訂正した商品名', imageUrl: IMAGE2 });
  assert.equal(saved.data.ok, true);
  assert.equal((await request('/reviews?productId=cross-necklace')).data.reviews[0].image_url, IMAGE2);
  assert.equal((await pool.query('SELECT count(*)::int n FROM review_photo_moderation')).rows[0].n, 0);
  assert.equal(await points(), 600);
  assert.equal((await editReview(submitted.data.reviewId, { productId: 'cross', imageUrl: null })).data.ok, true);
  assert.equal((await pool.query('SELECT product_handle FROM reviews WHERE id=$1', [submitted.data.reviewId])).rows[0].product_handle, null);
  assert.equal((await request('/reviews?productId=cross')).data.reviews.length, 1);
  assert.equal((await request('/reviews?productId=cross-necklace')).data.reviews.length, 0);
  assert.equal(await points(), 600);
});

test('repeated schema initialization preserves corrected listings, original identity and historical fallback', async () => {
  await pool.query("INSERT INTO reviews(customer_id,shop_domain,product_id,product_name,rating,body,image_url,status) VALUES('202',$1,'legacy','Legacy',5,'old',$2,'published')", [SHOP, IMAGE2]);
  const photo = (await submit()).data;
  assert.equal((await editReview(photo.reviewId, { productId: 'cross-necklace' })).data.ok, true);
  const originalRows = (await pool.query('SELECT * FROM reviews ORDER BY id')).rows;
  const originalModeration = (await pool.query('SELECT * FROM review_photo_moderation ORDER BY review_id')).rows;
  await initializePhotoSchema(pool);
  await initializePhotoSchema(pool);
  assert.deepEqual((await pool.query('SELECT * FROM reviews ORDER BY id')).rows, originalRows);
  assert.deepEqual((await pool.query('SELECT * FROM review_photo_moderation ORDER BY review_id')).rows, originalModeration);
  assert.equal((await request('/reviews?productId=legacy')).data.reviews[0].image_url, IMAGE2);
  assert.equal((await request('/reviews?productId=cross-necklace')).data.reviews[0].image_url, null);
  assert.equal(await points(), 100);
});

test('moderated review deletion cannot erase the award marker and reopen a legacy purchase', async () => {
  await pool.query('DELETE FROM review_purchases');
  await pool.query("INSERT INTO customer_products(customer_id,shop_domain,product_id,product_name) VALUES('101',$1,'cross','Cross Necklace')",[SHOP]);
  const photo=(await submit({purchaseId:null})).data;
  await service.approve(photo.reviewId,{revision:1});
  assert.equal((await request(`/admin/api/reviews/${photo.reviewId}`,{method:'DELETE',admin:true,body:{}})).status,409);
  assert.equal((await request(`/admin/api/reviews/${photo.reviewId}/delete`,{method:'POST',admin:true,body:{}})).status,409);
  assert.equal((await submit({purchaseId:null})).status,409);
  assert.equal(await points(),1100);
  assert.equal((await pool.query('SELECT count(*)::int n FROM review_photo_moderation')).rows[0].n,1);
});

test('deleting a historical customer review cannot reopen legacy rewards; manual reviews remain deletable', async () => {
  await pool.query('DELETE FROM review_purchases');
  await pool.query("INSERT INTO customer_products(customer_id,shop_domain,product_id,product_name) VALUES('101',$1,'cross','Cross Necklace')",[SHOP]);
  await pool.query("INSERT INTO reviews(customer_id,shop_domain,product_id,product_name,rating,body,image_url,status) VALUES('101',$1,'cross','Cross Necklace',5,'already awarded',$2,'published')",[SHOP,IMAGE]);
  await pool.query("UPDATE customer_points SET points=1100,total_earned=1100 WHERE customer_id='101'");
  assert.equal((await request('/admin/api/reviews/1',{method:'DELETE',admin:true,body:{}})).status,409);
  assert.equal((await request('/admin/api/reviews/1/delete',{method:'POST',admin:true,body:{}})).status,409);
  assert.equal((await submit({purchaseId:null})).status,409);
  assert.equal(await points(),1100);
  await pool.query("INSERT INTO reviews(customer_id,shop_domain,product_id,product_name,rating,body,image_url,status) VALUES('admin_manual_test',$1,'cross','Cross Necklace',5,'manual',$2,'published')",[SHOP,IMAGE]);
  assert.equal((await request('/admin/api/reviews/2/delete',{method:'POST',admin:true,body:{}})).data.ok,true);
});

test('admin mutations require Basic auth and same-origin JSON; rejection reason is required', async () => {
  await submit();
  const unauth=await fetch(origin+'/admin/api/reviews/1/photo-approve',{method:'POST',headers:{'Content-Type':'application/json',Origin:ORIGIN},body:'{"revision":1}'});
  assert.equal(unauth.status,401);
  assert.equal((await request('/admin/api/reviews/1/photo-approve',{method:'POST',admin:true,requestOrigin:'https://evil.example',body:{revision:1}})).status,403);
  assert.equal((await request('/admin/api/reviews/1/photo-approve',{method:'POST',admin:true,requestOrigin:null,body:{revision:1}})).status,403);
  assert.equal((await request('/admin/api/reviews/1/photo-reject',{method:'POST',admin:true,body:{revision:1,reason:' '}})).status,400);
  assert.equal(await points(),100);
});

test('cancelled purchase cannot be awarded after submission', async () => {
  await submit();
  await pool.query('UPDATE review_purchases SET cancelled_at=NOW() WHERE id=1');
  await assert.rejects(service.approve(1,{revision:1}),{status:409});
  assert.equal(await points(),100);
});

test('verified Shopify fallback is used only for a missing trusted address; failures remain unsent', async () => {
  const photo=(await submit()).data;
  await pool.query("UPDATE customer_points SET email=NULL WHERE customer_id='101'");
  let calls=0;
  const fallback=makeService({getCustomerEmail:async customerId=>{calls++;assert.equal(customerId,'101');return'updated@example.test';}});
  assert.equal((await fallback.reject(photo.reviewId,{revision:1,reason:'対象商品が写っていません。'})).emailStatus,'sent');
  assert.equal(calls,1);
  assert.equal(sent[0].message.to,'updated@example.test');
  assert.equal((await pool.query("SELECT email FROM customer_points WHERE customer_id='101'")).rows[0].email,'updated@example.test');
});

test('failed trusted-email lookup does not fall back to a submitted address or report delivery', async () => {
  const photo=(await submit()).data;
  await pool.query("UPDATE customer_points SET email=NULL WHERE customer_id='101'");
  const fallback=makeService({getCustomerEmail:async()=>{throw new Error('mock Shopify unavailable');}});
  const result=await fallback.reject(photo.reviewId,{revision:1,reason:'商品を確認できる写真をお願いします。'});
  assert.equal(result.emailStatus,'failed');
  assert.equal(sent.length,0);
  assert.equal((await pool.query('SELECT status FROM review_photo_email_outbox')).rows[0].status,'failed');
  assert.equal(await points(),100);
});

test('schema initialization failure disables photo operations instead of falling back to immediate points', async () => {
  const broken=createPhotoModeration({pool:{connect:async()=>{throw new Error('mock database denied');}},shop:SHOP,normalizePermanentImageUrl:normalizeImage,logger:quiet});
  assert.equal(await broken.ready,false);
  await assert.rejects(broken.ensureReady(),{status:503});
  await assert.rejects(broken.approve(1,{revision:1}),{status:503});
});

test('Resend retries use identical idempotency keys and SMTP reports sent only for an accepted recipient', async () => {
  const captures=[];
  const config=loadPhotoMailConfig({REVIEW_MAIL_FROM:'reviews@example.test',RESEND_API_KEY:'not-real'});
  const send=createPhotoMailer(config,{fetchImpl:async(url,options)=>{captures.push({url,options});return{ok:true,json:async()=>({id:'mock-resend'})};}});
  const message={from:'reviews@example.test',to:'verified@example.test',subject:'test',text:'stable same link'};
  await send(message,7); await send(message,7);
  assert.equal(captures[0].options.headers['Idempotency-Key'],captures[1].options.headers['Idempotency-Key']);
  assert.equal(captures[0].options.body,captures[1].options.body);
  const smtpConfig=loadPhotoMailConfig({REVIEW_MAIL_FROM:'reviews@example.test',SMTP_HOST:'smtp.example.test',SMTP_PORT:'587',SMTP_USER:'test',SMTP_PASS:'test-pass'});
  let options;
  const smtp=createPhotoMailer(smtpConfig,{smtpFactory:value=>{options=value;return{sendMail:async()=>({accepted:['verified@example.test'],messageId:'mock-smtp'})};}});
  assert.equal((await smtp(message,7)).id,'mock-smtp');
  assert.equal(options.requireTLS,true);
  const refused=createPhotoMailer(smtpConfig,{smtpFactory:()=>({sendMail:async()=>({accepted:[],rejected:['verified@example.test']})})});
  await assert.rejects(refused(message,8));
});
