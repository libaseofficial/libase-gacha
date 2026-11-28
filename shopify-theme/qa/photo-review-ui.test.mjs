import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { JSDOM } from 'jsdom';

const here = path.dirname(fileURLToPath(import.meta.url));
const script = fs.readFileSync(path.join(here, '../assets/libase-point-management.js'), 'utf8');
const locale = JSON.parse(fs.readFileSync(path.join(here, '../locales/review-photo-ja.json'), 'utf8')).libase.review_points;
const section = fs.readFileSync(path.join(here, '../sections/point-management.liquid'), 'utf8');
const mapping = Object.fromEntries([...section.matchAll(/^\s*(\w+): \{\{ 'libase\.review_points\.(\w+)'/gm)].map(match => [match[1], match[2]]));
const liquidDefaults = Object.fromEntries([...section.matchAll(/\{% assign (pm_\w+) = 'libase\.review_points\.(\w+)'/g)].map(match => [match[1], match[2]]));
for (const match of section.matchAll(/^\s*(\w+): \{\{ section\.settings\.\w+ \| default: (pm_\w+)/gm)) mapping[match[1]] = liquidDefaults[match[2]];
const messages = Object.fromEntries(Object.entries(mapping).map(([key, value]) => [key, locale[value].replace('{{ points }}', '__POINTS__').replace('{{ rating }}', '__RATING__')]));
const token = 'a'.repeat(64);
const key = 'libase:review-photos:501';
const tick = async () => { for (let i = 0; i < 8; i += 1) await new Promise(resolve => setImmediate(resolve)); };

async function setup(options = {}) {
  const dom = new JSDOM(`<!doctype html><html><body><div id="pm-main" tabindex="-1"></div><div id="pm-announcer" aria-live="polite"></div><div id="pm-modal-overlay" style="display:none"><div class="pm-modal" role="dialog"><button type="button" data-pm-close>close</button><div id="pm-modal-content"></div><p id="pm-form-error" role="alert" hidden></p></div></div></body></html>`, {
    url: 'https://libase.shop/pages/point',
    runScripts: 'outside-only',
    pretendToBeVisual: true
  });
  const { window } = dom;
  Object.defineProperty(window.document, 'readyState', { value: 'complete' });
  window.AbortController = AbortController;
  window.LibasePointManagementConfig = { customerId: '501', customerEmail: 'buyer@example.test', messages };
  const calls = [];
  const reply = (data, status = 200) => ({ ok: status >= 200 && status < 300, status, json: async () => data });
  window.fetch = async (url, config = {}) => {
    const call = { url, ...config };
    calls.push(call);
    if (options.handle) {
      const result = await options.handle(call, reply);
      if (result) return result;
    }
    if (url.includes('/my-points?')) return reply({ ok: true, points: 0 });
    if (url.includes('/history?')) return reply({ ok: true, history: [] });
    if (url.includes('/gacha-count?')) return reply({ ok: true, count: 0 });
    if (url.includes('/my-orders?')) return reply({ ok: true, products: [{ purchaseId: '99', productId: 'test-necklace', productName: 'Necklace <img src=x onerror=alert(1)>' }] });
    if (url.endsWith('/upload')) return reply({ ok: true, url: 'https://cdn.shopify.com/review.jpg' });
    if (url.endsWith('/reviews')) return reply({ ok: true, points: 0, reviewId: '8', photoStatus: 'pending', photoRevision: 1, pendingPoints: 1000, photoAccessToken: token });
    if (url.endsWith('/review-photos/8/resubmit')) return reply({ ok: true, points: 0, photoStatus: 'pending', photoRevision: 8, pendingPoints: 1000 });
    if (url.endsWith('/review-photos/8')) return reply({ ok: true, review: { id: '8', product_name: 'Necklace', image_url: 'https://cdn.shopify.com/review.jpg', photo_status: options.status || 'pending', photo_revision: 7, photo_rejection_reason: '<img src=x onerror=alert(1)> 商品が確認できません', photo_awarded_points: options.status === 'approved' ? 1000 : 0, pending_points: 1000 } });
    throw new Error('Unexpected test route');
  };
  if (options.saved) window.localStorage.setItem(key, JSON.stringify([{ id: '8', token, productName: 'Necklace' }]));
  if (options.storageFails) window.Storage.prototype.setItem = () => { throw new Error('storage blocked'); };
  if (options.damagedStorage) window.localStorage.setItem(key, '{');
  window.eval(script);
  await tick();
  return { dom, window, document: window.document, calls };
}

function choosePhoto(context, inputId = 'review-image', type = 'image/jpeg', size = 10) {
  const input = context.document.getElementById(inputId);
  const file = new context.window.File(['x'.repeat(size)], 'photo.jpg', { type });
  Object.defineProperty(input, 'files', { value: [file], configurable: true });
  input.dispatchEvent(new context.window.Event('change', { bubbles: true }));
}

function openAndFill(context) {
  context.document.querySelector('[data-pm-review]').click();
  context.document.querySelector('[data-pm-rating="4"]').click();
  context.document.getElementById('review-body').value = 'お気に入りです';
}

function submit(context, formId = 'pm-review-form') {
  context.document.getElementById(formId).dispatchEvent(new context.window.Event('submit', { bubbles: true, cancelable: true }));
}

test('写真投稿は0pt保留を表示し、購入IDとtokenを適切に扱う', async () => {
  const ctx = await setup();
  assert.equal(ctx.document.querySelectorAll('[onerror]').length, 0);
  openAndFill(ctx);
  assert.equal(ctx.document.querySelector('.pm-modal-product').textContent, 'Necklace <img src=x onerror=alert(1)>');
  choosePhoto(ctx);
  assert.match(ctx.document.getElementById('review-submit-btn').textContent, /承認後1,000pt/);
  submit(ctx);
  submit(ctx);
  await tick();
  const posts = ctx.calls.filter(call => call.url.endsWith('/reviews'));
  assert.equal(posts.length, 1);
  const payload = JSON.parse(posts[0].body);
  assert.equal(payload.purchaseId, '99');
  assert.equal(payload.imageUrl, 'https://cdn.shopify.com/review.jpg');
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /現在の付与は0pt/);
  assert.doesNotMatch(ctx.document.querySelector('.pm-review-success-text').textContent, /ポイントを付与しました/);
  assert.equal(JSON.parse(ctx.window.localStorage.getItem(key))[0].token, token);
  assert.equal(ctx.document.body.innerHTML.includes(token), false);
  ctx.document.querySelector('[data-pm-done]').click();
  await tick();
  const ownPhoto = ctx.calls.find(call => call.url.endsWith('/review-photos/8'));
  assert.equal(ownPhoto.headers.Authorization, `Bearer ${token}`);
  assert.equal(ownPhoto.url.includes(token), false);
  assert.match(ctx.document.getElementById('pm-photo-reviews').textContent, /審査中/);
  ctx.window.close();
});

test('テキスト500ptはAPIの付与結果をそのまま表示する', async () => {
  const ctx = await setup({ handle: (call, reply) => call.url.endsWith('/reviews') ? reply({ ok: true, points: 500, reviewId: 9 }) : null });
  openAndFill(ctx);
  submit(ctx);
  await tick();
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /500ポイントを付与しました/);
  assert.equal(ctx.window.localStorage.getItem(key), null);
  assert.equal(ctx.calls.some(call => call.url.endsWith('/upload')), false);
  ctx.window.close();
});

test('アップロード失敗はレビューを投稿せず再試行可能にする', async () => {
  const ctx = await setup({ handle: (call, reply) => call.url.endsWith('/upload') ? reply({ ok: false, message: '写真処理に失敗しました' }, 503) : null });
  openAndFill(ctx);
  choosePhoto(ctx);
  submit(ctx);
  await tick();
  assert.equal(ctx.calls.some(call => call.url.endsWith('/reviews')), false);
  assert.equal(ctx.document.getElementById('review-submit-btn').disabled, false);
  assert.match(ctx.document.getElementById('pm-form-error').textContent, /写真処理に失敗/);
  ctx.window.close();
});

test('localStorageの失敗で成功済みレビューを失敗扱いにしない', async () => {
  const ctx = await setup({ storageFails: true });
  openAndFill(ctx);
  choosePhoto(ctx);
  submit(ctx);
  await tick();
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /受け付けました/);
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /この端末に審査状況を保存/);
  assert.equal(ctx.document.getElementById('pm-form-error').hidden, true);
  ctx.window.close();
});

test('差し戻し理由を安全に表示し同じレビューに一度だけ再投稿する', async () => {
  const ctx = await setup({ saved: true, status: 'rejected' });
  assert.equal(ctx.document.querySelectorAll('[onerror]').length, 0);
  assert.match(ctx.document.querySelector('.pm-photo-reason').textContent, /<img src=x/);
  ctx.document.querySelector('[data-pm-resubmit]').click();
  assert.equal(ctx.document.getElementById('review-body'), null);
  choosePhoto(ctx, 'review-replacement-image');
  submit(ctx, 'pm-photo-form');
  submit(ctx, 'pm-photo-form');
  await tick();
  const posts = ctx.calls.filter(call => call.url.endsWith('/resubmit'));
  assert.equal(posts.length, 1);
  assert.equal(posts[0].headers.Authorization, `Bearer ${token}`);
  assert.deepEqual(JSON.parse(posts[0].body), { imageUrl: 'https://cdn.shopify.com/review.jpg', revision: 7 });
  assert.equal(ctx.calls.some(call => call.url.endsWith('/reviews')), false);
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /再投稿しました/);
  assert.match(ctx.document.querySelector('.pm-review-success-text').textContent, /現在の付与は0pt/);
  assert.equal(ctx.document.body.innerHTML.includes(token), false);
  ctx.window.close();
});

test('承認済み・審査中は再投稿ボタンを出さない', async () => {
  for (const status of ['pending', 'approved']) {
    const ctx = await setup({ saved: true, status });
    assert.equal(ctx.document.querySelector('[data-pm-resubmit]'), null);
    if (status === 'approved') assert.match(ctx.document.getElementById('pm-photo-reviews').textContent, /1,000ポイントを付与しました/);
    ctx.window.close();
  }
});

test('審査状況の取得失敗・壊れた保存情報は案内を表示する', async () => {
  const ctx = await setup({ saved: true, handle: (call, reply) => call.url.endsWith('/review-photos/8') ? reply({ ok: false }, 401) : null });
  assert.match(ctx.document.getElementById('pm-photo-reviews').textContent, /審査状況を取得できませんでした/);
  ctx.window.close();
  const broken = await setup({ damagedStorage: true });
  assert.match(broken.document.getElementById('pm-photo-reviews').textContent, /この端末に審査状況を保存/);
  broken.window.close();
});

test('未対応形式・空ファイルは送信前に拒否する', async () => {
  for (const [type, size] of [['image/svg+xml', 10], ['image/jpeg', 0]]) {
    const ctx = await setup();
    openAndFill(ctx);
    choosePhoto(ctx, 'review-image', type, size);
    submit(ctx);
    await tick();
    assert.equal(ctx.calls.some(call => call.url.endsWith('/upload')), false);
    assert.equal(ctx.document.getElementById('pm-form-error').hidden, false);
    assert.equal(ctx.document.getElementById('review-image').getAttribute('aria-invalid'), 'true');
    ctx.window.close();
  }
});

test('古いrevisionの差し戻しは成功画面を出さず状態再取得する', async () => {
  const ctx = await setup({ saved: true, status: 'rejected', handle: (call, reply) => call.url.endsWith('/resubmit') ? reply({ ok: false, message: '写真の状態が更新されています。' }, 409) : null });
  ctx.document.querySelector('[data-pm-resubmit]').click();
  choosePhoto(ctx, 'review-replacement-image');
  submit(ctx, 'pm-photo-form');
  await tick();
  assert.equal(ctx.document.querySelector('.pm-review-success'), null);
  assert.match(ctx.document.getElementById('pm-form-error').textContent, /状態が更新/);
  assert.equal(ctx.document.getElementById('pm-photo-submit').disabled, false);
  assert.equal(ctx.calls.filter(call => call.url.endsWith('/review-photos/8')).length, 2);
  ctx.window.close();
});

test('資格情報入りの画像URLは表示にも投稿にも使用しない', async () => {
  const ctx = await setup({ saved: true, handle: (call, reply) => {
    if (call.url.endsWith('/review-photos/8')) return reply({ ok: true, review: { id: '8', product_name: 'Necklace', image_url: 'https://name:secret@cdn.shopify.com/review.jpg', photo_status: 'pending', photo_revision: 1, photo_awarded_points: 0 } });
    if (call.url.endsWith('/upload')) return reply({ ok: true, url: 'https://name:secret@cdn.shopify.com/review.jpg' });
    return null;
  } });
  assert.equal(ctx.document.querySelector('#pm-photo-reviews img'), null);
  assert.equal(ctx.document.body.innerHTML.includes('name:secret'), false);
  openAndFill(ctx);
  choosePhoto(ctx);
  submit(ctx);
  await tick();
  assert.equal(ctx.calls.some(call => call.url.endsWith('/reviews')), false);
  assert.match(ctx.document.getElementById('pm-form-error').textContent, /アップロードできませんでした/);
  ctx.window.close();
});
