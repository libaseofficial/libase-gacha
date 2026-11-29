import express from 'express';
import basicAuth from 'express-basic-auth';
import { createHmac, timingSafeEqual } from 'node:crypto';
import { once } from 'node:events';
import { makeLiffSurvey } from './liff.mjs';
import { readConfig, SurveyError } from './form.mjs';
import { COUPON_MS, surveyShopify } from './shopify.mjs';
import { surveyStore } from './store.mjs';
import { adminPage, csvLine, infoPage, surveyPage } from './views.mjs';

const path = '/apps/libase-survey';
const adminPath = '/admin/survey';
const knownParams = ['logged_in_customer_id', 'path_prefix', 'shop', 'signature', 'timestamp'];
const mac = (secret, input) => createHmac('sha256', secret).update(input).digest('hex');
const matches = (received, expected) => typeof received === 'string' &&
  /^[a-f0-9]{64}$/.test(received) &&
  timingSafeEqual(Buffer.from(received, 'hex'), Buffer.from(expected, 'hex'));

export function proxyCustomer(query, { secret, shop, now = Date.now() }) {
  const params = new URLSearchParams(query);
  const keys = [...params.keys()].sort();
  if (keys.length !== knownParams.length || keys.some((key, index) => key !== knownParams[index])) return null;
  const customer = params.get('logged_in_customer_id');
  const stamp = params.get('timestamp');
  if (params.get('shop') !== shop || params.get('path_prefix') !== path ||
      !/^(?:[1-9]\d{0,19})?$/.test(customer) || !/^\d{10}$/.test(stamp) ||
      Math.abs(now - Number(stamp) * 1000) > 300000) return null;
  const input = keys.filter(key => key !== 'signature').map(key => `${key}=${params.get(key)}`).join('');
  return matches(params.get('signature'), mac(secret, input)) ? customer : null;
}

function formToken(secret, subject, expires = Date.now() + 7200000) {
  return `${expires}.${mac(secret, `libase-survey-form:${subject}:${expires}`)}`;
}

function validToken(secret, subject, token) {
  if (typeof token !== 'string' || !/^\d{13}\.[a-f0-9]{64}$/.test(token)) return false;
  const [expires, signature] = token.split('.');
  return Number(expires) > Date.now() && matches(signature, formToken(secret, subject, expires).split('.')[1]);
}

export function registerSurvey(app, { pool, shop, getAccessToken, env = process.env,
  store = surveyStore(pool, shop), shopify = surveyShopify({ shop, getAccessToken }) }) {
  const secret = env.LIBASE_SURVEY_PROXY_SECRET || env.SHOPIFY_CLIENT_SECRET;
  const enabled = env.LIBASE_SURVEY_ENABLED === 'true' && secret?.length >= 16;
  const formBody = express.urlencoded({ extended: false, limit: '32kb', parameterLimit: 600 });
  const noCache = (_req, res, next) => {
    res.set({ 'Cache-Control': 'private, no-store', 'X-Content-Type-Options': 'nosniff',
      'Referrer-Policy': 'no-referrer' });
    next();
  };
  function active(_req, res, next) {
    if (!enabled) return res.sendStatus(404);
    next();
  }

  const allowCustomer = id => !env.LIBASE_SURVEY_TEST_CUSTOMER_ID || id === env.LIBASE_SURVEY_TEST_CUSTOMER_ID;
  const storefront = express.Router();
  storefront.use(active, noCache, async (req, res, next) => {
    const customerId = proxyCustomer(req.originalUrl.split('?')[1], { secret, shop });
    if (customerId === null) return res.sendStatus(403);
    if (!customerId) return res.status(401).send(infoPage('ログインが必要です', 'マイページにログインしてからアンケートを開いてください。'));
    if (!allowCustomer(customerId)) {
      return res.status(404).send(infoPage('アンケート準備中', '現在公開準備中です。'));
    }
    req.surveyCustomer = customerId;
    req.surveyPath = path;
    next();
  });
  async function requireLine(customerId) {
    if (!(await shopify.tags(customerId)).includes('line')) {
      throw new SurveyError(403, 'マイページのプロフィールでLINE連携を済ませてから、アンケートを開いてください。');
    }
  }

  const form = express.Router();
  form.get('/', async (req, res) => {
    const customer = req.surveyCustomer;
    await requireLine(customer);
    const [config, row] = await Promise.all([store.form(), store.get(customer)]);
    res.send(surveyPage({ config, row, token: formToken(secret, customer), path: req.surveyPath, lineMode: req.surveyLine }));
  });

  storefront.get('/coupon', async (req, res) => {
    const customer = req.surveyCustomer;
    await requireLine(customer);
    const row = await store.get(customer);
    const expires = new Date(row?.coupon_started_at?.getTime() + COUPON_MS);
    if (!row?.coupon_queued || !Number.isFinite(expires.getTime())) {
      return res.status(404).send(infoPage('クーポン準備中', 'アンケートの回答後にご利用いただけます。',
        `<a href="${path}">アンケートを開く</a>`));
    }
    if (expires <= new Date()) {
      return res.status(410).send(infoPage('クーポンの有効期限が終了しました', 'ご回答ありがとうございました。'));
    }
    const expiry = new Intl.DateTimeFormat('ja-JP', {
      dateStyle: 'medium', timeStyle: 'short', timeZone: 'Asia/Tokyo'
    }).format(expires);
    const url = `https://libase.shop/discount/${encodeURIComponent(row.coupon_code)}?redirect=%2Fcollections%2Fall`;
    res.send(infoPage('アンケート特典 15%OFF', `クーポンコード ${row.coupon_code} ／ 有効期限 ${expiry}`,
      `<a class="button" href="${url}">15%OFFでお買い物する</a>`));
  });

  form.post('/', formBody, async (req, res) => {
    const customer = req.surveyCustomer;
    if (!validToken(secret, customer, req.body?.csrf)) throw new SurveyError(403, 'ページを開き直してから送信してください。');
    await requireLine(customer);
    let first;
    try {
      first = !(await store.get(customer))?.coupon_queued;
      await store.save(customer, req.body.version, req.body, { firstOnly: req.surveyInvite });
    } catch (error) {
      if (!(error instanceof SurveyError) || (req.surveyInvite && error.status === 409 && await store.get(customer))) throw error;
      const config = await store.form();
      const row = await store.get(customer);
      res.status(error.status).send(surveyPage({ config, row, token: formToken(secret, customer), path: req.surveyPath,
        lineMode: req.surveyLine, message: error.message, submitted: req.body.version === String(config.version) ? req.body : undefined }));
      return;
    }
    try {
      await store.sync(customer, shopify);
    } catch (error) {
      console.error('LIBASE survey sync:', error.message);
      res.status(503).send(infoPage('回答を保存しました', '連携処理に時間がかかっています。システムが自動で再試行します。',
        `<a href="${req.surveyPath}">アンケートを開く</a>`, req.surveyLine));
      return;
    }
    res.send(infoPage('ご回答ありがとうございます', first
      ? '15%OFFクーポンの配信を受け付けました。LIBASE公式LINEをご確認ください。'
      : 'アンケートの回答を更新しました。', req.surveyLine ? '' : undefined, req.surveyLine));
  });

  const handleError = (error, _req, res, next) => {
    if (res.headersSent) return next(error);
    if (error instanceof SurveyError) return res.status(error.status)
      .send(infoPage('LINEアンケート', error.message, _req.surveyLine ? '' : undefined, _req.surveyLine));
    console.error('LIBASE survey:', error.message);
    res.status(error.status === 413 ? 413 : 503).send(infoPage('LINEアンケート', '時間をおいてから、もう一度お試しください。'));
  };
  storefront.use(form, handleError);
  app.use('/survey', storefront);
  const liff = makeLiffSurvey({ env, secret, shopify, store, active, noCache, allowCustomer });
  liff.router.use('/answer', liff.authorize, form, handleError);
  app.use('/survey-line', liff.router);

  const admin = express.Router();
  const adminPassword = env.LIBASE_SURVEY_ADMIN_PASSWORD;
  admin.use(active, noCache);
  if (adminPassword?.length >= 16) {
    admin.use(basicAuth({ users: { admin: adminPassword }, challenge: true, realm: 'LIBASE LINE Survey' }));
  } else {
    admin.use((_req, res) => res.sendStatus(404));
  }
  admin.get('/', async (req, res) => {
    const [config, stats] = await Promise.all([store.form(), store.stats()]);
    res.send(adminPage({ config, stats, token: formToken(secret, 'admin'),
      message: req.query.saved === '1' ? 'アンケートの設定を保存しました。' : '' }));
  });
  admin.post('/', formBody, async (req, res) => {
    if (!validToken(secret, 'admin', req.body?.csrf)) throw new SurveyError(403, '管理画面を開き直してから保存してください。');
    const config = await store.form();
    const version = req.body.version;
    if (String(config.version) !== version) throw new SurveyError(409, '設定が更新されました。管理画面を開き直してください。');
    const updated = config.questions.map(question => ({
      id: question.id, label: req.body[`${question.id}-label`],
      options: Array.from({ length: question.options.length + 2 }, (_, index) => {
        const prefix = `${question.id}-${index}-`;
        return { id: req.body[prefix + 'id'], label: req.body[prefix + 'label'], tag: req.body[prefix + 'tag'] };
      }).filter(option => option.id || option.label || option.tag)
    }));
    const cleaned = readConfig(updated);
    if (!cleaned) throw new SurveyError(400, '質問文、選択肢ID、表示名、タグの入力を確認してください。選択肢IDとタグは質問内で重複できません。');
    await store.updateForm(Number(version), cleaned);
    res.redirect(303, adminPath + '?saved=1');
  });
  admin.get('/csv', async (_req, res) => {
    let after = '';
    let records = await store.exportPage(after);
    res.type('text/csv; charset=utf-8').attachment('libase-survey.csv');
    res.write('\uFEFF' + csvLine(['顧客ID', 'フォーム版', '初回回答日時', '更新日時',
      '性別', '職業', '恋人', '購入目的', 'アクセサリー', 'カラー', '予算', '大切な日', 'タグ', '配信処理連携済み', 'Shopify同期日時']));
    while (records.length && !res.destroyed) {
      for (const row of records) {
        const a = row.answers;
        const values = [a.gender, a.occupation, a.relationship, a.purpose, a.accessory, a.color, a.budget];
        const dates = Object.entries(a.dates || {}).map(([key, value]) => key + '=' + value);
        const line = csvLine([row.customer_id, row.form_version, row.first_answered_at.toISOString(),
          row.updated_at.toISOString(), ...values.map(value => value?.join(' / ')), dates.join(' / '),
          row.desired_tags.join(' / '), row.coupon_queued ? 'はい' : 'いいえ', row.synced_at?.toISOString()]);
        if (!res.write(line)) {
          const disconnected = new AbortController();
          const abort = () => disconnected.abort();
          res.once('close', abort);
          try { await once(res, 'drain', { signal: disconnected.signal }); }
          catch (error) { if (disconnected.signal.aborted) return; throw error; }
          finally { res.off('close', abort); }
        }
        after = row.customer_id;
      }
      records = records.length === 500 ? await store.exportPage(after) : [];
    }
    res.end();
  });
  admin.use(handleError);
  app.use(adminPath, admin);
  let retrying = false;
  if (enabled && env.LIBASE_SURVEY_RETRY !== 'false') {
    setInterval(async () => {
      if (retrying) return;
      retrying = true;
      try {
        for (const { customer_id: customerId } of await store.pending()) {
          await store.markRetry(customerId);
          try { await store.sync(customerId, shopify, true); }
          catch (error) { console.error('LIBASE survey retry:', error.message); }
        }
      } catch (error) {
        console.error('LIBASE survey pending queue:', error.message);
      } finally {
        retrying = false;
      }
    }, 60000).unref();
  }
  return { remove: customerId => store.remove(customerId) };
}
