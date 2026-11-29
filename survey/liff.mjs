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
