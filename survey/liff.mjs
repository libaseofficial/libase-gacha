import express from 'express';
import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { SurveyError } from './form.mjs';

const BASE = '/survey-line';
export const LIFF_ANSWER = BASE + '/answer';
const cookieName = '__Host-libase-line-survey';
const lifetime = 60 * 60 * 1000;
const invitationLifetime = 48 * 60 * 60 * 1000;
const customerIdPattern = /^[1-9]\d{0,19}$/;
const lineId = /^U[0-9a-f]{32}$/i;

export async function verifyLineToken(idToken, clientId, request = fetch) {
  if (typeof idToken !== 'string' || idToken.length > 6000 ||
      !/^[\w-]+\.[\w-]+\.[\w-]+$/.test(idToken)) return null;
  const result = await request('https://api.line.me/oauth2/v2.1/verify', {
    method: 'POST',
    body: new URLSearchParams({ id_token: idToken, client_id: clientId }),
    signal: AbortSignal.timeout(8000)
  });
  if (result.status === 400 || result.status === 401) return null;
  if (!result.ok) throw new Error('LINE token verification unavailable');
  const data = await result.json();
  return data.iss === 'https://access.line.me' && data.aud === clientId &&
    Number.isFinite(data.exp) && data.exp > Date.now() / 1000 && lineId.test(data.sub) ? data.sub : null;
}

function invitationCodec(secret) {
  const key = createHash('sha256').update('libase-survey-invite:v1:').update(secret).digest();
  const fingerprint = value => createHmac('sha256', key).update(value).digest('hex');
  function seal(payload) {
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', key, iv);
    const ciphertext = Buffer.concat([cipher.update(JSON.stringify(payload)), cipher.final()]);
    return Buffer.concat([iv, cipher.getAuthTag(), ciphertext]).toString('base64url');
  }
  function open(token) {
    if (typeof token !== 'string' || !/^[A-Za-z0-9_-]{80,512}$/.test(token)) return null;
    try {
      const bytes = Buffer.from(token, 'base64url');
      const decipher = createDecipheriv('aes-256-gcm', key, bytes.subarray(0, 12));
      decipher.setAuthTag(bytes.subarray(12, 28));
      return JSON.parse(Buffer.concat([decipher.update(bytes.subarray(28)), decipher.final()]));
    } catch {
      return null;
    }
  }
  return { seal, open, fingerprint };
}

function flowAuthorized(header, secret) {
  if (!header || !secret) return false;
  const hashed = value => createHash('sha256').update(value).digest();
  return timingSafeEqual(hashed(header), hashed('Bearer ' + secret));
}

function sessionFor(secret) {
  const digest = (label, value) => createHmac('sha256', secret).update(label).update(':').update(value).digest('hex');
  const identity = subject => digest('libase-survey-line-user', subject);
  return {
    issue(customerId, subject) {
      const body = [customerId, identity(subject), Date.now() + lifetime].join('.');
      return body + '.' + digest('libase-survey-line-session', body);
    },
    read(value) {
      if (!/^\d{1,20}\.[a-f0-9]{64}\.\d{13}\.[a-f0-9]{64}$/.test(value || '')) return null;
      const [customer, fingerprint, expires, mac] = value.split('.');
      const expected = digest('libase-survey-line-session', [customer, fingerprint, expires].join('.'));
      if (Number(expires) <= Date.now() ||
          !timingSafeEqual(Buffer.from(mac, 'hex'), Buffer.from(expected, 'hex'))) return null;
      return { customer, fingerprint };
    },
    identity
  };
}

function landing(id, inviteMode) {
  return `<!doctype html><html lang="ja"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>LIBASE LINEアンケート</title>
<style>body{margin:0;background:#faf7f2;color:#27221d;font:16px/1.7 system-ui,sans-serif}
main{max-width:36rem;margin:10vh auto;padding:24px}button{font:inherit;padding:8px 18px}</style></head>
<body><main><h1>LIBASE LINEアンケート</h1><p id="status" role="status">LINEでアンケートを開いています…</p>
<button id="close" hidden>LINEに戻る</button></main>
<script src="https://static.line-scdn.net/liff/edge/2/sdk.js"></script>
<script>
const status = document.getElementById('status');
const close = document.getElementById('close');
async function start() {
  await liff.init({ liffId: ${JSON.stringify(id)} });
  if (!liff.isInClient()) {
    status.textContent = 'LIBASE公式LINEのトークからアンケートを開いてください。';
    return;
  }
  close.hidden = false;
  close.addEventListener('click', () => liff.closeWindow());
  if (!liff.isLoggedIn() || !liff.getIDToken()) {
    status.textContent = 'LINEアカウントで認証できませんでした。トークから開き直してください。';
    return;
  }
  const response = await fetch('${BASE}/session', {
    method:'POST', headers:{'Content-Type':'application/json'}, cache:'no-store',
    body:JSON.stringify({ idToken:liff.getIDToken(), invite: ${inviteMode ? "new URLSearchParams(location.hash.slice(1)).get('invite')" : 'null'} })
  });
  if (response.ok) {
    history.replaceState(null, '', location.pathname);
    return location.replace('${LIFF_ANSWER}');
  }
  const data = await response.json();
  status.textContent = data.message;
}
start().catch(() => { status.textContent = 'アンケートを開けませんでした。LINEのトークから開き直してください。'; });
</script></body></html>`;
}

export function makeLiffSurvey({ env, secret, shopify, store, active, noCache, allowCustomer, verify = verifyLineToken }) {
  const router = express.Router();
  const clientId = env.LIBASE_SURVEY_LINE_CHANNEL_ID;
  const liffId = env.LIBASE_SURVEY_LIFF_ID;
  const origin = env.LIBASE_SURVEY_LIFF_ORIGIN || 'https://libase-gacha.onrender.com';
  const configured = /^\d{8,20}$/.test(clientId || '') &&
    new RegExp('^' + clientId + '-[A-Za-z0-9]+$').test(liffId || '');
  const session = configured && sessionFor(secret);
  const inviteMode = env.LIBASE_SURVEY_LINE_MODE === 'invite';
  const flowSecret = env.LIBASE_SURVEY_INVITE_SECRET;
  const invites = inviteMode && flowSecret?.length >= 32 && invitationCodec(flowSecret);
  router.use(active, noCache, (_req, res, next) => session && (!inviteMode || invites) ? next() : res.sendStatus(404));

  router.get('/start', (_req, res) => {
    res.set('Content-Security-Policy', "default-src 'none'; script-src 'self' https://static.line-scdn.net 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' https://*.line.me https://*.line-apps.com https://*.line-scdn.net; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    res.send(landing(liffId, inviteMode));
  });

  router.post('/invite', express.json({ limit: '2kb' }), async (req, res) => {
    if (!invites || !flowAuthorized(req.get('authorization'), flowSecret)) return res.sendStatus(403);
    const customer = typeof req.body?.customer === 'string'
      ? req.body.customer.replace(/^gid:\/\/shopify\/Customer\//, '') : '';
    if (!customerIdPattern.test(customer) || !allowCustomer(customer)) return res.json({ url: '' });
    const linked = await shopify.lineForCustomer(customer);
    if (!linked || await store.get(customer)) return res.json({ url: '' });
    const token = invites.seal({ customer, line: invites.fingerprint(linked), expires: Date.now() + invitationLifetime });
    res.json({ url: `https://liff.line.me/${liffId}/#invite=${token}` });
  });

  router.post('/session', express.json({ limit: '8kb' }), async (req, res) => {
    if (req.get('origin') !== origin) return res.sendStatus(403);
    const subject = await verify(req.body?.idToken, clientId);
    if (!subject) return res.status(401).json({ message: 'LINEで認証できませんでした。トークから開き直してください。' });
    if (invites) {
      const grant = invites.open(req.body?.invite);
      if (!grant || grant.session || !customerIdPattern.test(grant.customer) || !(grant.expires > Date.now())) {
        return res.status(410).json({ message: 'アンケートリンクの有効期限が終了しました。' });
      }
      if (!allowCustomer(grant.customer)) return res.status(404).json({ message: '現在公開準備中です。' });
      const linked = await shopify.lineForCustomer(grant.customer);
      if (!linked || invites.fingerprint(linked) !== grant.line) {
        return res.status(403).json({ message: 'このアンケートリンクはご利用いただけません。' });
      }
      if (await store.get(grant.customer)) return res.status(409).json({ message: 'このアンケートは回答済みです。' });
      const expires = Math.min(grant.expires, Date.now() + lifetime);
      res.cookie(cookieName, invites.seal({ ...grant, expires, session: true }), {
        httpOnly: true, secure: true, sameSite: 'strict', path: '/', maxAge: expires - Date.now()
      });
      return res.sendStatus(204);
    }
    const customerId = await shopify.customerForLine(subject);
    if (!customerId) return res.status(403).json({ message: 'LIBASEマイページでLINE連携してから、トークでアンケートを開いてください。' });
    if (!allowCustomer(customerId)) return res.status(404).json({ message: '現在公開準備中です。' });
    res.cookie(cookieName, session.issue(customerId, subject), {
      httpOnly: true, secure: true, sameSite: 'strict', path: '/', maxAge: lifetime
    });
    res.sendStatus(204);
  });

  async function authorize(req, res, next) {
    req.surveyLine = true;
    const value = (req.get('cookie') || '').split(';').map(part => part.trim())
      .find(part => part.startsWith(cookieName + '='))?.slice(cookieName.length + 1);
    if (invites) {
      const grant = invites.open(value);
      if (!grant?.session || !customerIdPattern.test(grant.customer) || !(grant.expires > Date.now())) {
        throw new SurveyError(410, 'LINEトークのアンケート案内から開き直してください。');
      }
      if (!allowCustomer(grant.customer)) throw new SurveyError(404, '現在公開準備中です。');
      const linked = await shopify.lineForCustomer(grant.customer);
      if (!linked || invites.fingerprint(linked) !== grant.line) throw new SurveyError(403, 'このアンケートリンクはご利用いただけません。');
      if (await store.get(grant.customer)) throw new SurveyError(409, 'このアンケートは回答済みです。');
      req.surveyCustomer = grant.customer;
      req.surveyPath = LIFF_ANSWER;
      req.surveyInvite = true;
      return next();
    }
    const loggedIn = session.read(value);
    if (!loggedIn) return res.redirect(303, BASE + '/start');
    if (!allowCustomer(loggedIn.customer)) throw new SurveyError(404, '現在公開準備中です。');
    const linked = await shopify.lineForCustomer(loggedIn.customer);
    if (!linked || session.identity(linked) !== loggedIn.fingerprint) {
      throw new SurveyError(403, 'LINE連携を確認し、トークからアンケートを開き直してください。');
    }
    req.surveyCustomer = loggedIn.customer;
    req.surveyPath = LIFF_ANSWER;
    next();
  }

  router.use((error, _req, res, next) => {
    if (res.headersSent) return next(error);
    console.error('LIBASE LIFF session:', error.name);
    res.status(error.status === 413 ? 413 : 503).json({ message: '時間をおいて、LINEのトークから開き直してください。' });
  });
  return { router, authorize };
}
import express from 'express';
import { createHmac, timingSafeEqual } from 'node:crypto';
import { SurveyError } from './form.mjs';

const BASE = '/survey-line';
export const LIFF_ANSWER = BASE + '/answer';
const cookieName = '__Host-libase-line-survey';
const lifetime = 60 * 60 * 1000;
const lineId = /^U[0-9a-f]{32}$/i;

export async function verifyLineToken(idToken, clientId, request = fetch) {
  if (typeof idToken !== 'string' || idToken.length > 6000 ||
      !/^[\w-]+\.[\w-]+\.[\w-]+$/.test(idToken)) return null;
  const result = await request('https://api.line.me/oauth2/v2.1/verify', {
    method: 'POST',
    body: new URLSearchParams({ id_token: idToken, client_id: clientId }),
    signal: AbortSignal.timeout(8000)
  });
  if (result.status === 400 || result.status === 401) return null;
  if (!result.ok) throw new Error('LINE token verification unavailable');
  const data = await result.json();
  return data.iss === 'https://access.line.me' && data.aud === clientId &&
    Number.isFinite(data.exp) && data.exp > Date.now() / 1000 && lineId.test(data.sub) ? data.sub : null;
}

function sessionFor(secret) {
  const digest = (label, value) => createHmac('sha256', secret).update(label).update(':').update(value).digest('hex');
  const identity = subject => digest('libase-survey-line-user', subject);
  return {
    issue(customerId, subject) {
      const body = [customerId, identity(subject), Date.now() + lifetime].join('.');
      return body + '.' + digest('libase-survey-line-session', body);
    },
    read(value) {
      if (!/^\d{1,20}\.[a-f0-9]{64}\.\d{13}\.[a-f0-9]{64}$/.test(value || '')) return null;
      const [customer, fingerprint, expires, mac] = value.split('.');
      const expected = digest('libase-survey-line-session', [customer, fingerprint, expires].join('.'));
      if (Number(expires) <= Date.now() ||
          !timingSafeEqual(Buffer.from(mac, 'hex'), Buffer.from(expected, 'hex'))) return null;
      return { customer, fingerprint };
    },
    identity
  };
}

function landing(id) {
  return `<!doctype html><html lang="ja"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>LIBASE LINEアンケート</title>
<style>body{margin:0;background:#faf7f2;color:#27221d;font:16px/1.7 system-ui,sans-serif}
main{max-width:36rem;margin:10vh auto;padding:24px}button{font:inherit;padding:8px 18px}</style></head>
<body><main><h1>LIBASE LINEアンケート</h1><p id="status" role="status">LINEでアンケートを開いています…</p>
<button id="close" hidden>LINEに戻る</button></main>
<script src="https://static.line-scdn.net/liff/edge/2/sdk.js"></script>
<script>
const status = document.getElementById('status');
const close = document.getElementById('close');
async function start() {
  await liff.init({ liffId: ${JSON.stringify(id)} });
  if (!liff.isInClient()) {
    status.textContent = 'LIBASE公式LINEのトークからアンケートを開いてください。';
    return;
  }
  close.hidden = false;
  close.addEventListener('click', () => liff.closeWindow());
  if (!liff.isLoggedIn() || !liff.getIDToken()) {
    status.textContent = 'LINEアカウントで認証できませんでした。トークから開き直してください。';
    return;
  }
  const response = await fetch('${BASE}/session', {
    method:'POST', headers:{'Content-Type':'application/json'}, cache:'no-store',
    body:JSON.stringify({ idToken:liff.getIDToken() })
  });
  if (response.ok) return location.replace('${LIFF_ANSWER}');
  const data = await response.json();
  status.textContent = data.message;
}
start().catch(() => { status.textContent = 'アンケートを開けませんでした。LINEのトークから開き直してください。'; });
</script></body></html>`;
}

export function makeLiffSurvey({ env, secret, shopify, active, noCache, allowCustomer, verify = verifyLineToken }) {
  const router = express.Router();
  const clientId = env.LIBASE_SURVEY_LINE_CHANNEL_ID;
  const liffId = env.LIBASE_SURVEY_LIFF_ID;
  const origin = env.LIBASE_SURVEY_LIFF_ORIGIN || 'https://libase-gacha.onrender.com';
  const configured = /^\d{8,20}$/.test(clientId || '') &&
    new RegExp('^' + clientId + '-[A-Za-z0-9]+$').test(liffId || '');
  const session = configured && sessionFor(secret);
  router.use(active, noCache, (_req, res, next) => session ? next() : res.sendStatus(404));

  router.get('/start', (_req, res) => {
    res.set('Content-Security-Policy', "default-src 'none'; script-src 'self' https://static.line-scdn.net 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' https://*.line.me https://*.line-apps.com https://*.line-scdn.net; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    res.send(landing(liffId));
  });

  router.post('/session', express.json({ limit: '8kb' }), async (req, res) => {
    if (req.get('origin') !== origin) return res.sendStatus(403);
    const subject = await verify(req.body?.idToken, clientId);
    if (!subject) return res.status(401).json({ message: 'LINEで認証できませんでした。トークから開き直してください。' });
    const customerId = await shopify.customerForLine(subject);
    if (!customerId) return res.status(403).json({ message: 'LIBASEマイページでLINE連携してから、トークでアンケートを開いてください。' });
    if (!allowCustomer(customerId)) return res.status(404).json({ message: '現在公開準備中です。' });
    res.cookie(cookieName, session.issue(customerId, subject), {
      httpOnly: true, secure: true, sameSite: 'strict', path: '/', maxAge: lifetime
    });
    res.sendStatus(204);
  });

  async function authorize(req, res, next) {
    req.surveyLine = true;
    const value = (req.get('cookie') || '').split(';').map(part => part.trim())
      .find(part => part.startsWith(cookieName + '='))?.slice(cookieName.length + 1);
    const loggedIn = session.read(value);
    if (!loggedIn) return res.redirect(303, BASE + '/start');
    if (!allowCustomer(loggedIn.customer)) throw new SurveyError(404, '現在公開準備中です。');
    const linked = await shopify.lineForCustomer(loggedIn.customer);
    if (!linked || session.identity(linked) !== loggedIn.fingerprint) {
      throw new SurveyError(403, 'LINE連携を確認し、トークからアンケートを開き直してください。');
    }
    req.surveyCustomer = loggedIn.customer;
    req.surveyPath = LIFF_ANSWER;
    next();
  }

  router.use((error, _req, res, next) => {
    if (res.headersSent) return next(error);
    console.error('LIBASE LIFF session:', error.name);
    res.status(error.status === 413 ? 413 : 503).json({ message: '時間をおいて、LINEのトークから開き直してください。' });
  });
  return { router, authorize };
}
