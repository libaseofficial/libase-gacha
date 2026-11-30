import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { once } from 'node:events';
import { test } from 'node:test';
import { PGlite } from '@electric-sql/pglite';
import express from 'express';
import { questions, readAnswers, readConfig, tagsFor, READY_TAG } from './form.mjs';
import { proxyCustomer, registerSurvey } from './router.mjs';
import { surveyShopify } from './shopify.mjs';
import { surveyStore } from './store.mjs';
import { makeLiffSurvey, verifyLineToken } from './liff.mjs';

const shop = 's62nix-7r.myshopify.com';
const secret = 'test-only-proxy-secret-1234';
const body = {
  occupation: 'high-school', relationship: 'yes', purpose: ['partner-gift', 'pair'],
  accessory: ['necklace', 'ring'], color: 'silver', budget: '5000-9999',
  'month-anniversary': '02', 'day-anniversary': '29'
};

function signed(customer, timestamp = Math.floor(Date.now() / 1000)) {
  const values = { logged_in_customer_id: customer, path_prefix: '/apps/libase-survey', shop, timestamp };
  const data = Object.entries(values).map(([key, value]) => key + '=' + value).join('');
  return new URLSearchParams({ ...values, signature: createHmac('sha256', secret).update(data).digest('hex') });
}

test('Shopify proxy accepts authenticated and anonymous signed requests and rejects tampering and stale requests', () => {
  const args = { shop, secret };
  const query = signed('321');
  assert.equal(proxyCustomer(query, args), '321');
  assert.equal(proxyCustomer(signed(''), args), '');
  query.append('logged_in_customer_id', '765');
  assert.equal(proxyCustomer(query, args), null);
  assert.equal(proxyCustomer(signed('321', 1000000000), args), null);
  assert.equal(proxyCustomer(String(signed('321')).replace('321', '765'), args), null);
});

test('form validates IDs, multi-select and real month/day combinations and maps tags', () => {
  const answers = readAnswers(questions, body);
  assert.equal(answers.dates.anniversary, '02-29');
  assert.deepEqual(tagsFor(questions, answers).slice(0, 4), [
    'libase-survey:occupation:high-school', 'libase-survey:relationship:yes',
    'libase-survey:purpose:partner-gift', 'libase-survey:purpose:pair'
  ]);
  assert.throws(() => readAnswers(questions, { ...body, color: ['any', 'silver'] }), /カラー/);
  assert.throws(() => readAnswers(questions, { ...body, 'day-anniversary': '30' }), /大切な日/);
  assert.throws(() => readAnswers(questions, { ...body, purpose: ['pair', 'pair'] }), /用途/);
  assert.throws(() => readAnswers(questions, { ...body, gender: 'fake' }), /性別/);
  assert.deepEqual(readConfig(questions), questions);
});

test('saved response survives failure, recovers with the same coupon and never reissues on edits', async () => {
  const db = new PGlite();
  const pool = {
    query: (sql, args) => sql.startsWith('CREATE TABLE') ? db.exec(sql) : db.query(sql, args),
    async connect() {
      return {
        query: (sql, args) => db.query(sql, args),
        release() {}
      };
    }
  };
  try {
    const store = surveyStore(pool, shop);
    assert.equal((await store.form()).version, 1);
    await store.updateForm(1, questions);
    assert.equal((await store.form()).version, 2);

    const couponCalls = [];
    const tags = ['line', 'existing'];
    const shopify = {
      tags: async () => tags,
      async syncTags(_id, _current, desired) {
        tags.splice(2, tags.length, ...desired);
      },
      async queueCoupon(row) {
        couponCalls.push([row.coupon_code, row.coupon_started_at.getTime()]);
        if (couponCalls.length === 1) throw new Error('Temporary Shopify error');
      }
    };
    await store.save('321', '2', body, { firstOnly: true });
    await assert.rejects(store.save('321', '2', { ...body, accessory: ['watch'] }, { firstOnly: true }),
      /回答済み/);
    assert.deepEqual((await store.get('321')).answers.accessory, ['necklace', 'ring']);
    await assert.rejects(store.sync('321', shopify), /Temporary Shopify/);
    assert.equal((await store.get('321')).coupon_queued, false);
    assert.equal((await store.pending())[0].customer_id, '321');
    await store.sync('321', shopify);
    await store.save('321', '2', { ...body, accessory: ['watch'] });
    await store.sync('321', shopify);
    assert.equal(couponCalls.length, 2);
    assert.deepEqual(couponCalls[0], couponCalls[1]);
    assert.ok(tags.includes('existing'));
    assert.ok(tags.includes('libase-survey:accessory:watch'));
    assert.ok(!tags.includes('libase-survey:accessory:ring'));
    assert.equal(Number((await store.stats()).queued), 1);
    assert.equal((await store.exportPage(''))[0].answers.accessory[0], 'watch');
    await store.remove('321');
    assert.equal(await store.get('321'), undefined);
  } finally {
    await db.close();
  }
});

test('discount is customer-specific and Flow is queued only after coupon details exist', async () => {
  const operations = [];
  const shopify = surveyShopify({
    shop, getAccessToken: async () => 'test',
    async fetcher(_url, request) {
      const payload = JSON.parse(request.body);
      operations.push(payload);
      const query = payload.query;
      const data = query.includes('codeDiscountNodeByCode') ? { codeDiscountNodeByCode: null }
        : query.includes('discountCodeBasicCreate') ? { discountCodeBasicCreate: { codeDiscountNode: { id: '1' }, userErrors: [] } }
        : query.includes('metafieldsSet') ? { metafieldsSet: { userErrors: [] } }
        : query.includes('SurveyCustomer') ? { customer: { tags: ['line'] } }
        : { tagsAdd: { userErrors: [] } };
      return Response.json({ data });
    }
  });
  await shopify.queueCoupon({ customer_id: '321', coupon_code: 'TEST', coupon_started_at: new Date() });
  const input = operations[1].variables.input;
  assert.deepEqual(input.context, { customers: { add: ['gid://shopify/Customer/321'] } });
  assert.equal(input.usageLimit, 1);
  assert.equal(Date.parse(input.endsAt) - Date.parse(input.startsAt), 7 * 86400000);
  assert.deepEqual(input.customerGets.value, { discountAmount: { amount: "500", appliesOnEachItem: false } });
  assert.equal(operations[2].variables.fields[0].value, 'TEST');
  assert.deepEqual(operations.at(-1).variables.tags, [READY_TAG]);
});

test('storefront requires a signed customer and CSRF token tied to that customer', async () => {
  const app = express();
  registerSurvey(app, {
    shop, env: {
      LIBASE_SURVEY_ENABLED: 'true', LIBASE_SURVEY_PROXY_SECRET: secret,
      LIBASE_SURVEY_RETRY: 'false', LIBASE_SURVEY_ADMIN_PASSWORD: 'test-only-admin-password'
    },
    store: {
      form: async () => ({ version: 1, questions }),
      stats: async () => ({ total: 0, queued: 0, pending: 0, tags: [] }),
      get: async () => null,
      save: async () => {},
      sync: async () => {}
    },
    shopify: { tags: async customer => customer === '999' ? [] : ['line'] }
  });
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}/survey`;
  try {
    const admin = new URL('/admin/survey', base);
    assert.equal((await fetch(admin)).status, 401);
    const authorization = 'Basic ' + Buffer.from('admin:test-only-admin-password').toString('base64');
    assert.match(await (await fetch(admin, { headers: { authorization } })).text(), /LINEアンケート管理/);
    assert.equal((await fetch(base)).status, 403);
    assert.equal((await fetch(base + '?' + signed(''))).status, 401);
    assert.equal((await fetch(base + '?' + signed('999'))).status, 403);
    const response = await fetch(base + '?' + signed('321'));
    assert.equal(response.status, 200);
    const csrf = (await response.text()).match(/name="csrf" value="([^"]+)"/)[1];
    const form = new URLSearchParams({ csrf, version: '1' });
    assert.equal((await fetch(base + '?' + signed('765'), { method: 'POST', body: form })).status, 403);
    const result = await fetch(base + '?' + signed('321'), { method: 'POST', body: form });
    assert.match(await result.text(), /配信を受け付けました/);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});

test('LINE identity comes from the official verifier for this channel', async () => {
  const subject = 'U' + 'a'.repeat(32);
  const clientId = '1234567890';
  const verification = async (url, init) => {
    assert.equal(url, 'https://api.line.me/oauth2/v2.1/verify');
    assert.equal(init.body.get('client_id'), clientId);
    return Response.json({ iss: 'https://access.line.me', aud: clientId, exp: Date.now() / 1000 + 60, sub: subject });
  };
  assert.equal(await verifyLineToken('a.b.c', clientId, verification), subject);
  assert.equal(await verifyLineToken(subject, clientId, verification), null);
  assert.equal(await verifyLineToken('a.b.c', clientId, async () =>
    Response.json({ iss: 'https://access.line.me', aud: 'another-channel', exp: Date.now() / 1000 + 60, sub: subject })), null);
});

test('LIFF endpoint requires verified identity and rechecks the active LINE link', async () => {
  const app = express();
  const originalSubject = 'U' + 'b'.repeat(32);
  let linked = originalSubject;
  const origin = 'https://survey.example';
  const liff = makeLiffSurvey({
    env: { LIBASE_SURVEY_LINE_CHANNEL_ID: '1234567890', LIBASE_SURVEY_LIFF_ID: '1234567890-AbC123',
      LIBASE_SURVEY_LIFF_ORIGIN: origin },
    secret,
    active: (_req, _res, next) => next(),
    noCache: (_req, _res, next) => next(),
    allowCustomer: id => id === '321',
    shopify: {
      customerForLine: async sub => sub === originalSubject ? '321' : null,
      lineForCustomer: async id => id === '321' ? linked : null
    },
    verify: async token => token === 'valid' ? originalSubject : null
  });
  liff.router.get('/answer', liff.authorize, (req, res) => res.send(req.surveyCustomer));
  liff.router.use((error, _req, res, _next) => res.sendStatus(error.status || 500));
  app.use('/survey-line', liff.router);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}/survey-line`;
  const exchange = (idToken, requestOrigin = origin) => fetch(base + '/session', {
    method: 'POST', headers: { origin: requestOrigin, 'content-type': 'application/json' },
    body: JSON.stringify({ idToken, customerId: '765' })
  });
  const answer = cookie => fetch(base + '/answer', {
    redirect: 'manual', headers: cookie ? { cookie } : undefined
  });
  try {
    assert.equal((await answer()).status, 303);
    assert.equal((await exchange('valid', 'https://other.example')).status, 403);
    assert.equal((await exchange('unverified')).status, 401);
    const response = await exchange('valid');
    assert.equal(response.status, 204);
    const cookieHeader = response.headers.get('set-cookie');
    assert.match(cookieHeader, /HttpOnly; Secure; SameSite=Strict/);
    const cookie = cookieHeader.split(';')[0];
    assert.equal(await (await answer(cookie)).text(), '321');
    assert.equal((await answer(cookie.replace('321', '765'))).status, 303);
    linked = 'U' + 'c'.repeat(32);
    assert.equal((await answer(cookie)).status, 403);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});

test('invite links are minted only by Flow and cannot select, reuse or reveal a different customer', async () => {
  const app = express();
  const origin = 'https://survey.example';
  const previousOrigin = 'https://previous.example';
  const inviteSecret = 'invitation-test-secret-with-32-bytes';
  const intendedLine = 'U' + 'a'.repeat(32);
  let linked = intendedLine;
  let answered = false;
  const liff = makeLiffSurvey({
    env: {
      LIBASE_SURVEY_LINE_CHANNEL_ID: '1234567890', LIBASE_SURVEY_LIFF_ID: '1234567890-AbC123',
      LIBASE_SURVEY_LIFF_ORIGIN: `${origin}, ${previousOrigin}`,
      LIBASE_SURVEY_LINE_MODE: 'invite', LIBASE_SURVEY_INVITE_SECRET: inviteSecret
    },
    secret,
    active: (_req, _res, next) => next(), noCache: (_req, _res, next) => next(),
    allowCustomer: id => id === '321',
    store: { get: async id => id === '321' && answered ? { answers: { private: true } } : null },
    shopify: { lineForCustomer: async id => id === '321' ? linked : null },
    verify: async token => token === 'valid' ? 'U' + 'c'.repeat(32) : null
  });
  liff.router.get('/answer', liff.authorize, (req, res) => res.json({ customer: req.surveyCustomer, firstOnly: req.surveyInvite }));
  liff.router.use((error, _req, res, _next) => res.sendStatus(error.status || 500));
  app.use('/survey-line', liff.router);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}/survey-line`;
  const post = (path, body, headers = {}) => fetch(base + path, {
    method: 'POST', headers: { 'content-type': 'application/json', origin, ...headers }, body: JSON.stringify(body)
  });
  const issue = (customer, bearer = inviteSecret) => post('/invite', { customer }, { authorization: 'Bearer ' + bearer });
  const exchange = (invite, idToken = 'valid', requestOrigin = origin) =>
    post('/session', { invite, idToken, customerId: '999' }, { origin: requestOrigin });
  const answer = cookie => fetch(base + '/answer', { headers: { cookie } });
  try {
    assert.equal((await issue('321', 'bad')).status, 403);
    assert.equal((await (await issue('777')).json()).url, '');
    const { url } = await (await issue('gid://shopify/Customer/321')).json();
    const { hash } = new URL(url);
    const token = hash.slice('#invite='.length);
    assert.equal((await exchange(token, 'bad')).status, 401);
    assert.equal((await exchange(token, 'valid', previousOrigin)).status, 204);
    assert.equal((await exchange(token, 'valid', `${origin}.other.example`)).status, 403);
    assert.equal((await exchange((token[0] === 'A' ? 'B' : 'A') + token.slice(1))).status, 410);
    const cookie = (await exchange(token)).headers.get('set-cookie').split(';')[0];
    assert.deepEqual(await (await answer(cookie)).json(), { customer: '321', firstOnly: true });
    linked = 'U' + 'd'.repeat(32);
    assert.equal((await answer(cookie)).status, 403);
    linked = intendedLine;
    answered = true;
    assert.equal((await answer(cookie)).status, 409);
    assert.equal((await exchange(token)).status, 409);
    assert.equal((await (await issue('321')).json()).url, '');
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});
