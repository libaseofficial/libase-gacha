import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { JSDOM } from 'jsdom';

const root = fileURLToPath(new URL('../public/', import.meta.url));
const adminHtml = fs.readFileSync(root + 'admin.html', 'utf8');
const adminInline = [...adminHtml.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(m => m[1]).join('\n');
const adminScript = fs.readFileSync(root + 'admin-review-photos.js', 'utf8');
const customerHtml = fs.readFileSync(root + 'review-photo.html', 'utf8');
const customerScript = fs.readFileSync(root + 'review-photo.js', 'utf8');
const token = 'a'.repeat(43);
const image = 'https://cdn.shopify.com/s/files/1/0937/7952/5936/files/review.jpg';
const tick = async () => { for (let i = 0; i < 8; i++) await new Promise(resolve => setImmediate(resolve)); };
const response = (body, status = 200) => ({ ok: status >= 200 && status < 300, status, json: async () => structuredClone(body) });
const row = (id, photo_status, extra = {}) => ({ id, product_id: 'cross-necklace', product_name: 'Cross Necklace', author_name: '購入者', email: 'buyer@example.test', created_at: '2026-11-28T00:00:00Z', rating: 4, body: '写真を投稿しました', image_url: image, status: 'hidden', photo_status, photo_revision: 1, photo_awarded_points: photo_status === 'approved' ? 1000 : 0, ...extra });

async function admin(reviews, options = {}) {
  const dom = new JSDOM(adminHtml, { runScripts: 'outside-only', url: 'https://libase-gacha.onrender.com/admin' });
  const { window: w } = dom;
  const state = { reviews, emailConfigured: options.emailConfigured ?? true, calls: [], alerts: [] };
  w.alert = message => { state.alerts.push(message); };
  w.confirm = () => true;
  w.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  w.HTMLDialogElement.prototype.close = function () { this.open = false; this.dispatchEvent(new w.Event('close')); };
  w.fetch = async (url, init = {}) => {
    state.calls.push({ url, init });
    if (url === '/admin/api/rewards') return response([]);
    if (url === '/admin/api/reviews') return response(state.reviews);
    if (url === '/admin/api/review-photos/config') return response({ ok: true, emailConfigured: state.emailConfigured });
    if (options.post) return options.post(url, init, state);
    return response({ ok: true });
  };
  w.eval(adminInline + '\n' + adminScript);
  await w.loadReviews();
  await tick();
  return { w, state, close: () => w.close() };
}

function click(w, selector) { w.document.querySelector(selector).click(); }
function submit(w, id) { w.document.getElementById(id).dispatchEvent(new w.Event('submit', { bubbles: true, cancelable: true })); }
function rows(w) { return w.document.querySelectorAll('#reviews-table tr[data-review-id]'); }

async function customer(review, options = {}) {
  const dom = new JSDOM(customerHtml, { runScripts: 'outside-only', url: options.url || `https://libase-gacha.onrender.com/review-photo.html#review=42&token=${token}` });
  const { window: w } = dom;
  const state = { review, calls: [] };
  w.HTMLElement.prototype.scrollIntoView = () => {};
  w.URL.createObjectURL = () => 'blob:preview';
  w.URL.revokeObjectURL = () => {};
  w.fetch = async (url, init = {}) => {
    state.calls.push({ url, init });
    if (url === '/review-photos/42') return options.get?.(url, init, state) || response({ ok: true, review: state.review });
    if (url === '/upload') return options.upload?.(url, init, state) || response({ ok: true, url: image });
    if (url === '/review-photos/42/resubmit') return options.resubmit?.(url, init, state) || response({ ok: true, points: 0, photoStatus: 'pending' });
    throw new Error('Unexpected fetch');
  };
  w.eval(customerScript);
  await tick();
  return { w, state, close: () => w.close() };
}

function attachFile(w, type = 'image/jpeg', size = 4) {
  const file = new w.File([new Uint8Array(size)], 'photo.jpg', { type });
  const input = w.document.getElementById('photo-file');
  Object.defineProperty(input, 'files', { value: [file], configurable: true });
  input.dispatchEvent(new w.Event('change', { bubbles: true }));
}

test('admin escapes review and reason content; legacy photos cannot be approved; filters match state', async () => {
  const ctx = await admin([
    row(1, 'pending', { body: '<img src=x onerror=alert(1)>', product_name: '<svg onload=alert(1)>', author_name: '\" onclick=alert(1) x=\"' }),
    row(2, 'rejected', { photo_rejection_reason: '<img onerror=alert(1)>', photo_email_status: 'failed' }),
    row(3, 'approved'), row(4, null)
  ]);
  const { w } = ctx;
  assert.equal(rows(w).length, 4);
  assert.equal(w.document.querySelectorAll('#reviews-table [onerror], #reviews-table [onload], #reviews-table button[onclick]').length, 0);
  assert.ok(w.document.querySelector('#reviews-table').textContent.includes('<img src=x onerror=alert(1)>'));
  assert.equal(w.document.querySelectorAll('[data-review-action="approve"]').length, 1);
  assert.equal(w.document.querySelector('[data-review-id="4"] [data-review-action="approve"]'), null);
  w.document.getElementById('photo-review-filter').value = 'pending';
  w.document.getElementById('photo-review-filter').dispatchEvent(new w.Event('change'));
  assert.equal(rows(w).length, 1);
  assert.equal(rows(w)[0].dataset.reviewId, '1');
  ctx.close();
});

test('admin blocks duplicate approval clicks and sends revision using existing browser authentication', async () => {
  let resolveApproval;
  const ctx = await admin([row(1, 'pending')], { post: (url, init, state) => new Promise(resolve => {
    resolveApproval = () => { state.reviews[0].photo_status = 'approved'; state.reviews[0].photo_awarded_points = 1000; resolve(response({ ok: true, points: 1000 })); };
  }) });
  const { w, state } = ctx;
  click(w, '[data-review-action="approve"]');
  click(w, '[data-review-action="approve"]');
  assert.equal(state.calls.filter(c => c.url.endsWith('/photo-approve')).length, 1);
  const call = state.calls.find(c => c.url.endsWith('/photo-approve'));
  assert.deepEqual(JSON.parse(call.init.body), { revision: 1 });
  assert.equal(call.init.credentials, 'same-origin');
  assert.equal(call.init.headers.Authorization, undefined);
  resolveApproval();
  await tick();
  assert.equal(w.document.querySelector('[data-review-action="approve"]'), null);
  assert.match(w.document.getElementById('photo-review-feedback').textContent, /1,000ポイントを付与/);
  ctx.close();
});

test('admin requires a rejection reason and truthfully reports unsent email', async () => {
  const ctx = await admin([row(1, 'pending')], { emailConfigured: false, post: (url, init, state) => {
    state.reviews[0].photo_status = 'rejected';
    state.reviews[0].photo_rejection_reason = JSON.parse(init.body).reason;
    state.reviews[0].photo_email_status = 'pending';
    return response({ ok: true, points: 0, emailStatus: 'pending' });
  } });
  const { w, state } = ctx;
  click(w, '[data-review-action="reject"]');
  submit(w, 'photo-reject-form');
  assert.equal(state.calls.filter(c => c.url.endsWith('/photo-reject')).length, 0);
  assert.match(w.document.getElementById('photo-reject-error').textContent, /入力/);
  w.document.getElementById('photo-reject-reason').value = '対象商品が写っていません。';
  submit(w, 'photo-reject-form');
  await tick();
  assert.equal(state.calls.filter(c => c.url.endsWith('/photo-reject')).length, 1);
  assert.match(w.document.getElementById('photo-review-feedback').textContent, /メールはまだ送信できていません/);
  assert.equal(w.document.querySelector('[data-review-action="retry"]').disabled, true);
  state.emailConfigured = true;
  await w.loadReviews();
  assert.equal(w.document.querySelector('[data-review-action="retry"]').disabled, false);
  ctx.close();
});

test('admin handles a stale revision without reporting approval success and refreshes state', async () => {
  const ctx = await admin([row(1, 'pending')], { post: (url, init, state) => {
    state.reviews[0].photo_revision = 2;
    return response({ ok: false, message: '写真が更新されました。再確認してください。' }, 409);
  } });
  click(ctx.w, '[data-review-action="approve"]');
  await tick();
  assert.match(ctx.w.document.getElementById('photo-review-feedback').textContent, /写真が更新/);
  assert.equal(ctx.state.calls.filter(c => c.url.endsWith('/photo-approve')).length, 1);
  assert.ok(ctx.w.document.querySelector('[data-review-action="approve"]'));
  ctx.close();
});

test('admin allows recovery of an interrupted sending email and waits for sent confirmation', async () => {
  let retries = 0;
  const ctx = await admin([row(1, 'rejected', { photo_email_status: 'sending' })], { post: (url, init, state) => {
    const emailStatus = ++retries === 1 ? 'sending' : 'sent';
    state.reviews[0].photo_email_status = emailStatus;
    return response({ ok: true, points: 0, emailStatus });
  } });
  assert.match(ctx.w.document.querySelector('[data-review-action="retry"]').textContent, /再試行/);
  click(ctx.w, '[data-review-action="retry"]');
  await tick();
  assert.match(ctx.w.document.getElementById('photo-review-feedback').textContent, /送信処理中/);
  assert.doesNotMatch(ctx.w.document.getElementById('reviews-table').textContent, /送信済み/);
  click(ctx.w, '[data-review-action="retry"]');
  await tick();
  assert.match(ctx.w.document.getElementById('photo-review-feedback').textContent, /メールを送りました/);
  assert.equal(ctx.w.document.querySelector('[data-review-action="retry"]'), null);
  assert.equal(ctx.state.calls.filter(c => c.url.endsWith('/photo-email-retry')).length, 2);
  ctx.close();
});

test('admin displays the server reason when deletion of a moderated review is refused', async () => {
  const message = '写真審査のあるレビューは削除できません。非公開にしてください。';
  const ctx = await admin([row(1, 'approved')], { post: () => response({ ok: false, message }, 409) });
  click(ctx.w, '[data-review-action="delete"]');
  await tick();
  assert.deepEqual(ctx.state.alerts, [message]);
  assert.equal(rows(ctx.w).length, 1);
  assert.equal(ctx.state.calls.filter(c => c.url.endsWith('/delete')).length, 1);
  const call = ctx.state.calls.find(c => c.url.endsWith('/delete'));
  assert.equal(call.init.credentials, 'same-origin');
  assert.equal(call.init.headers['Content-Type'], 'application/json');
  assert.deepEqual(JSON.parse(call.init.body), {});
  ctx.close();
});

test('admin rejection reason limit matches the server limit of 1000 characters', async () => {
  const ctx = await admin([row(1, 'pending')]);
  click(ctx.w, '[data-review-action="reject"]');
  const reason = ctx.w.document.getElementById('photo-reject-reason');
  assert.equal(reason.maxLength, 1000);
  reason.value = '写'.repeat(1001);
  submit(ctx.w, 'photo-reject-form');
  await tick();
  assert.equal(ctx.state.calls.filter(c => c.url.endsWith('/photo-reject')).length, 0);
  assert.match(ctx.w.document.getElementById('photo-reject-error').textContent, /1,000文字以内/);
  ctx.close();
});

for (const photoStatus of ['pending', 'approved', 'rejected']) {
  test(`admin can correct the product handle and name of a ${photoStatus} photo review without changing its photo or award`, async () => {
    const original = row(1, photoStatus, { product_id: '10019366273328' });
    const ctx = await admin([original], { post: (url, init, state) => {
      assert.equal(url, '/admin/api/reviews/1/edit');
      const edit = JSON.parse(init.body);
      state.reviews[0] = { ...state.reviews[0], product_id: edit.productId, product_name: edit.productName };
      return response({ ok: true });
    } });
    const { w, state } = ctx;
    click(w, '[data-review-id="1"] [data-review-action="edit"]');
    const handle = w.document.getElementById('edit-review-product-id');
    const name = w.document.getElementById('edit-review-product-name');
    assert.equal(handle.value, original.product_id);
    assert.equal(name.value, original.product_name);
    assert.equal(handle.disabled, false);
    assert.equal(name.disabled, false);
    assert.equal(w.document.getElementById('edit-review-image-url').disabled, true);
    assert.equal(w.document.getElementById('edit-review-photo-note').hidden, false);

    handle.value = ' organic-pebble-necklace ';
    name.value = ' Organic Pebble Necklace ';
    await w.saveReviewEdit();
    await tick();

    const editCalls = state.calls.filter(call => call.url.endsWith('/edit'));
    assert.equal(editCalls.length, 1);
    assert.equal(editCalls[0].init.method, 'POST');
    assert.deepEqual(JSON.parse(editCalls[0].init.body), {
      authorName: original.author_name,
      email: original.email,
      productId: 'organic-pebble-necklace',
      productName: 'Organic Pebble Necklace',
      rating: original.rating,
      status: original.status,
      title: null,
      body: original.body,
      imageUrl: original.image_url
    });
    assert.equal(state.reviews[0].photo_status, photoStatus);
    assert.equal(state.reviews[0].photo_awarded_points, original.photo_awarded_points);
    assert.equal(w.document.getElementById('review-edit-modal').classList.contains('open'), false);
    assert.deepEqual(state.alerts, ['✅ レビューを保存しました']);
    assert.equal(w.document.querySelector('#reviews-table .review-product-link').href, 'https://libase.shop/products/organic-pebble-necklace');
    click(w, '[data-review-id="1"] [data-review-action="edit"]');
    assert.equal(handle.value, 'organic-pebble-necklace');
    assert.equal(name.value, 'Organic Pebble Necklace');
    ctx.close();
  });
}

test('admin keeps only moderated photos locked, restores legacy photo editing and renders reply text safely', async () => {
  const ctx = await admin([row(1, 'pending', { body: '<img src=x onerror=alert(1)>' }), row(2, null)]);
  click(ctx.w, '[data-review-id="1"] [data-review-action="edit"]');
  assert.equal(ctx.w.document.getElementById('edit-review-image-url').disabled, true);
  assert.equal(ctx.w.document.getElementById('edit-review-product-id').disabled, false);
  assert.equal(ctx.w.document.getElementById('edit-review-product-name').disabled, false);
  click(ctx.w, '[data-review-id="2"] [data-review-action="edit"]');
  assert.equal(ctx.w.document.getElementById('edit-review-image-url').disabled, false);
  assert.equal(ctx.w.document.getElementById('edit-review-photo-note').hidden, true);
  click(ctx.w, '[data-review-id="1"] [data-review-action="reply"]');
  assert.equal(ctx.w.document.querySelector('#reply-review-content [onerror]'), null);
  ctx.close();
});

test('customer keeps token out of URLs and uses a Bearer header; pending photo has no resubmit form', async () => {
  const ctx = await customer(row(42, 'pending'));
  assert.equal(ctx.w.location.hash, '');
  assert.ok(!ctx.w.location.href.includes(token));
  assert.equal(ctx.w.sessionStorage.getItem('libase.review-photo.42'), token);
  assert.equal(ctx.state.calls[0].url, '/review-photos/42');
  assert.equal(ctx.state.calls[0].init.headers.Authorization, `Bearer ${token}`);
  assert.equal(ctx.w.document.getElementById('photo-resubmit-form').hidden, true);
  submit(ctx.w, 'photo-resubmit-form');
  await tick();
  assert.equal(ctx.state.calls.length, 1);
  ctx.close();
});

test('customer rejection reason is text, and successful reupload returns to pending without new review or points', async () => {
  const ctx = await customer(row(42, 'rejected', { photo_rejection_reason: '<img src=x onerror=alert(1)>別の商品です。' }));
  assert.equal(ctx.w.document.getElementById('photo-resubmit-form').hidden, false);
  assert.equal(ctx.w.document.querySelector('#photo-rejection [onerror]'), null);
  attachFile(ctx.w);
  submit(ctx.w, 'photo-resubmit-form');
  submit(ctx.w, 'photo-resubmit-form');
  await tick();
  assert.equal(ctx.state.calls.filter(c => c.url === '/upload').length, 1);
  const calls = ctx.state.calls.filter(c => c.url.endsWith('/resubmit'));
  assert.equal(calls.length, 1);
  assert.deepEqual(JSON.parse(calls[0].init.body), { imageUrl: image, revision: 1 });
  assert.equal(calls[0].init.headers.Authorization, `Bearer ${token}`);
  assert.equal(ctx.w.document.getElementById('photo-resubmit-form').hidden, true);
  assert.equal(ctx.w.document.getElementById('photo-status').dataset.status, 'pending');
  assert.match(ctx.w.document.getElementById('photo-status-description').textContent, /現在の付与は0ポイント/);
  ctx.close();
});

test('customer stops on failed upload and rejects unsupported image type before sending', async () => {
  const ctx = await customer(row(42, 'rejected'), { upload: () => response({ ok: false, message: '画像保存に失敗しました' }, 500) });
  attachFile(ctx.w, 'image/svg+xml');
  submit(ctx.w, 'photo-resubmit-form');
  await tick();
  assert.equal(ctx.state.calls.length, 1);
  attachFile(ctx.w);
  submit(ctx.w, 'photo-resubmit-form');
  await tick();
  assert.equal(ctx.state.calls.filter(c => c.url.endsWith('/resubmit')).length, 0);
  assert.match(ctx.w.document.getElementById('photo-feedback').textContent, /画像保存に失敗/);
  assert.equal(ctx.w.document.getElementById('photo-submit').disabled, false);
  ctx.close();
});

test('customer invalid token is not retried and no account identifier can authorize resubmit', async () => {
  const ctx = await customer(row(42, 'rejected'), { get: () => response({ ok: false }, 401) });
  assert.equal(ctx.w.document.getElementById('photo-review-content').hidden, true);
  assert.equal(ctx.w.document.getElementById('photo-load-retry').hidden, true);
  assert.match(ctx.w.document.getElementById('photo-feedback').textContent, /リンクは無効/);
  ctx.close();
  const noToken = await customer(row(42, 'rejected'), { url: 'https://libase-gacha.onrender.com/review-photo.html?review=42&customerId=123' });
  assert.equal(noToken.state.calls.length, 0);
  assert.match(noToken.w.document.getElementById('photo-feedback').textContent, /再投稿用リンク/);
  noToken.close();
});

test('customer stale resubmit stays unawarded and presents reload action', async () => {
  const ctx = await customer(row(42, 'rejected'), { resubmit: () => response({ ok: false, message: '新しい写真が登録されています。確認状況を再読み込みしてください。' }, 409) });
  attachFile(ctx.w);
  submit(ctx.w, 'photo-resubmit-form');
  await tick();
  assert.match(ctx.w.document.getElementById('photo-feedback').textContent, /再読み込み/);
  assert.equal(ctx.w.document.getElementById('photo-load-retry').hidden, false);
  assert.equal(ctx.w.document.getElementById('photo-status').dataset.status, 'rejected');
  ctx.close();
});
