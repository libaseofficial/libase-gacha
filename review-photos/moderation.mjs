import crypto from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { loadPhotoMailConfig, createPhotoMailer, emailToken, rejectionMail, photoMailError, validRecipient } from './mail.mjs';
import { normalizeReviewPhotoImageUrl } from './images.mjs';

export const PHOTO_POINTS = 1000;
export const hashPhotoToken = token => crypto.createHash('sha256').update(token).digest('hex');

export function photoError(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
}

export function validPhotoId(value) {
  const text = String(value || '');
  if (!/^[1-9]\d{0,9}$/.test(text) || Number(text) > 2147483647) {
    throw photoError(400, 'レビューIDが正しくありません。');
  }
  return text;
}

export function validRevision(value) {
  if (!Number.isInteger(value) || value <= 0 || value > 2147483646) {
    throw photoError(400, '写真の版情報が正しくありません。ページを再読み込みしてください。');
  }
  return value;
}

function validToken(value) {
  if (typeof value !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(value)) {
    throw photoError(401, 'この再投稿リンクは使用できません。最新のメールまたは投稿したブラウザから開いてください。');
  }
  return value;
}

export async function initializePhotoSchema(pool) {
  const migrations = await Promise.all([
    '../migrations/20261128_review_photo_moderation.sql',
    '../migrations/20261204_review_product_handles.sql'
  ].map(path => readFile(new URL(path, import.meta.url), 'utf8')));
  const client = await pool.connect();
  try { for (const sql of migrations) await client.query(sql); }
  catch (error) {
    try { await client.query('ROLLBACK'); } catch (_) { /* preserve original error */ }
    throw error;
  } finally { client.release(); }
}

const PUBLIC_FIELDS = row => ({
  id: row.review_id,
  product_name: row.product_name,
  image_url: row.image_url,
  photo_status: row.photo_status,
  photo_revision: Number(row.photo_revision),
  photo_rejection_reason: row.photo_rejection_reason || null,
  photo_awarded_points: Number(row.photo_awarded_points),
  pending_points: row.photo_status === 'pending' ? PHOTO_POINTS : 0
});

export function createPhotoModeration({
  pool, shop, normalizePermanentImageUrl, env = process.env,
  mailConfig: suppliedConfig, mailer: suppliedMailer, autoMigrate = true,
  getCustomerEmail,
  logger = console
}) {
  let config;
  try { config = suppliedConfig || loadPhotoMailConfig(env); }
  catch (_) {
    logger.error('Review photo mail configuration is invalid; mail delivery is disabled.');
    config = loadPhotoMailConfig({});
  }
  const sendMail = suppliedMailer || createPhotoMailer(config);
  const ready = (autoMigrate ? initializePhotoSchema(pool) : Promise.resolve()).then(() => true).catch(() => {
    logger.error('Review photo schema initialization failed; photo submissions and moderation are disabled.');
    return false;
  });

  async function ensureReady() {
    if (!await ready) throw photoError(503, '写真レビューの受付を一時停止しています。時間をおいてお試しください。');
  }

  async function transaction(callback) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await callback(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      try { await client.query('ROLLBACK'); } catch (_) { /* preserve original error */ }
      throw error;
    } finally { client.release(); }
  }

  async function readReview(client, id, lock = false) {
    const result = await client.query(
      `SELECT m.*, r.product_name, r.product_id, r.image_url, r.customer_id, r.shop_domain, r.purchase_id
       FROM reviews r
       JOIN review_photo_moderation m ON m.review_id = r.id
       WHERE r.id = $1 AND r.shop_domain = $2
       ${lock ? 'FOR UPDATE OF r, m' : ''}`,
      [id, shop]
    );
    if (!result.rows[0]) throw photoError(404, '写真審査の対象が見つかりません。既存レビューへの再付与はできません。');
    return result.rows[0];
  }

  async function authorize(client, row, token, write = false) {
    const candidate = hashPhotoToken(validToken(token));
    const expected = row.access_token_hash;
    if (expected?.length === 64 && crypto.timingSafeEqual(Buffer.from(candidate, 'hex'), Buffer.from(expected, 'hex'))) return;
    const matched = await client.query(
      `SELECT photo_revision FROM review_photo_email_tokens
       WHERE review_id = $1 AND token_hash = $2
       ORDER BY photo_revision DESC LIMIT 1`,
      [row.review_id, candidate]
    );
    if (!matched.rows[0]) throw photoError(401, 'この再投稿リンクは使用できません。最新のメールから開いてください。');
    if (write && Number(matched.rows[0].photo_revision) !== Number(row.photo_revision)) {
      throw photoError(409, 'このリンクの写真はすでに更新されています。最新の差し戻しメールから再投稿してください。');
    }
  }

  function sameRevision(row, revision) {
    if (Number(row.photo_revision) !== validRevision(revision)) {
      throw photoError(409, '写真が更新されています。ページを再読み込みして最新の写真を確認してください。');
    }
  }

  async function registerPending(client, reviewId) {
    await ensureReady();
    const token = crypto.randomBytes(32).toString('base64url');
    await client.query(
      `INSERT INTO review_photo_moderation (review_id, access_token_hash)
       VALUES ($1, $2)`,
      [reviewId, hashPhotoToken(token)]
    );
    return { photoStatus: 'pending', photoRevision: 1, pendingPoints: PHOTO_POINTS, photoAccessToken: token };
  }

  async function get(id, token) {
    await ensureReady();
    validPhotoId(id); validToken(token);
    let row;
    try { row = await readReview(pool, id); }
    catch (error) {
      if (error.status === 404) throw photoError(401, 'この再投稿リンクは使用できません。最新のメールから開いてください。');
      throw error;
    }
    await authorize(pool, row, token);
    return { ok: true, review: PUBLIC_FIELDS(row) };
  }

  async function resubmit(id, token, { imageUrl, revision } = {}) {
    await ensureReady();
    validPhotoId(id); validToken(token); validRevision(revision);
    let image;
    try { image = normalizeReviewPhotoImageUrl(imageUrl); }
    catch (error) { throw photoError(400, error.message); }
    if (!image) throw photoError(400, '再投稿する写真を選択してください。');

    return transaction(async client => {
      const row = await readReview(client, id, true);
      await authorize(client, row, token, true);
      sameRevision(row, revision);
      if (row.photo_status !== 'rejected' || Number(row.photo_awarded_points) !== 0) {
        throw photoError(409, '写真を再投稿できるのは差し戻し中のレビューのみです。');
      }
      await client.query('UPDATE reviews SET image_url = $1, updated_at = NOW() WHERE id = $2', [image, id]);
      await client.query(
        `UPDATE review_photo_moderation
         SET photo_status = 'pending', photo_revision = photo_revision + 1,
             photo_rejection_reason = NULL, photo_submitted_at = NOW(), photo_reviewed_at = NULL,
             photo_email_status = 'not_required', photo_email_error = NULL, updated_at = NOW()
         WHERE review_id = $1`, [id]
      );
      await client.query(
        `UPDATE review_photo_email_outbox SET status = 'cancelled', lease_until = NULL, updated_at = NOW()
         WHERE review_id = $1 AND photo_revision = $2 AND status IN ('pending', 'failed', 'sending')`,
        [id, revision]
      );
      return {
        ok: true, points: 0, reviewId: Number(id), photoStatus: 'pending',
        photoRevision: revision + 1, pendingPoints: PHOTO_POINTS,
        message: '写真を再投稿しました。確認後、承認された場合に1,000ポイントを付与します。'
      };
    });
  }

  async function approve(id, { revision } = {}) {
    await ensureReady();
    validPhotoId(id); validRevision(revision);
    return transaction(async client => {
      const row = await readReview(client, id, true);
      sameRevision(row, revision);
      if (row.photo_status === 'approved' && Number(row.photo_awarded_points) === PHOTO_POINTS) {
        return { ok: true, points: 0, photoStatus: 'approved', photoAwardedPoints: PHOTO_POINTS, alreadyApproved: true, message: 'この写真は承認済みです。追加のポイント付与はありません。' };
      }
      if (row.photo_status !== 'pending' || Number(row.photo_awarded_points) !== 0) {
        throw photoError(409, '審査待ちの写真のみ承認できます。最新の状態を確認してください。');
      }
      if (!row.image_url) throw photoError(409, '審査する写真がありません。');
      if (row.purchase_id) {
        const purchase = await client.query(
          `SELECT id FROM review_purchases WHERE id = $1 AND customer_id = $2 AND shop_domain = $3
           AND product_id = $4 AND cancelled_at IS NULL FOR UPDATE`,
          [row.purchase_id, row.customer_id, shop, row.product_id]
        );
        if (!purchase.rows[0]) throw photoError(409, '購入情報を確認できないためポイントを付与できません。キャンセル状況をご確認ください。');
      }
      await client.query(
        `INSERT INTO customer_points (customer_id, shop_domain, points, total_earned) VALUES ($1, $2, $3, $3)
         ON CONFLICT (customer_id, shop_domain) DO UPDATE
         SET points = customer_points.points + $3, total_earned = customer_points.total_earned + $3, updated_at = NOW()`,
        [row.customer_id, shop, PHOTO_POINTS]
      );
      const log = await client.query(
        `INSERT INTO point_logs (customer_id, shop_domain, points_change, type, reason)
         VALUES ($1, $2, $3, 'review', $4) RETURNING id`,
        [row.customer_id, shop, PHOTO_POINTS, `写真レビュー承認ポイント（レビューID: ${id}）`]
      );
      await client.query(
        `UPDATE review_photo_moderation
         SET photo_status = 'approved', photo_rejection_reason = NULL, photo_reviewed_at = NOW(),
             photo_awarded_points = $2, photo_awarded_at = NOW(), photo_point_log_id = $3, updated_at = NOW()
         WHERE review_id = $1`,
        [id, PHOTO_POINTS, log.rows[0].id]
      );
      return { ok: true, points: PHOTO_POINTS, photoStatus: 'approved', photoAwardedPoints: PHOTO_POINTS, message: '写真を承認し、1,000ポイントを付与しました。' };
    });
  }

  async function trustedEmail(client, customerId) {
    // Only the signed Shopify customer/order webhooks write this email field.
    // Never use reviews.email or the submitted form's email for notification.
    const result = await client.query(
      'SELECT email FROM customer_points WHERE customer_id = $1 AND shop_domain = $2',
      [customerId, shop]
    );
    const saved = validRecipient(result.rows[0]?.email);
    if (saved || !getCustomerEmail) return saved;
    try {
      const verified = validRecipient(await getCustomerEmail(customerId));
      if (verified) {
        await client.query(
          'UPDATE customer_points SET email = $3, updated_at = NOW() WHERE customer_id = $1 AND shop_domain = $2',
          [customerId, shop, verified]
        );
      }
      return verified;
    } catch (_) {
      logger.warn('Verified customer email could not be retrieved; photo notification remains unsent.');
      return null;
    }
  }

  async function deliverRejection(id, revision) {
    const claimed = await transaction(async client => {
      const row = await readReview(client, id, true);
      if (Number(row.photo_revision) !== revision || row.photo_status !== 'rejected') {
        return { skip: true, emailStatus: row.photo_email_status, photoStatus: row.photo_status };
      }
      const result = await client.query(
        `SELECT *, lease_until > NOW() AS active_lease FROM review_photo_email_outbox
         WHERE review_id = $1 AND photo_revision = $2 FOR UPDATE`, [id, revision]
      );
      const outbox = result.rows[0];
      if (!outbox) throw photoError(409, '送信対象の通知が見つかりません。');
      if (outbox.status === 'sent' || (outbox.status === 'sending' && outbox.active_lease)) {
        return { skip: true, emailStatus: outbox.status, photoStatus: 'rejected' };
      }
      let errorMessage = null;
      if (!config.emailConfigured) errorMessage = 'メール送信設定が未設定のため、まだ送信されていません。設定後に再送してください。';
      const to = await trustedEmail(client, row.customer_id);
      if (!to && !errorMessage) errorMessage = 'Shopify由来の確認済みメールアドレスが見つかりません。顧客情報を確認して再送してください。';
      if (errorMessage) {
        const status = !config.emailConfigured ? 'pending' : 'failed';
        await client.query(
          `UPDATE review_photo_email_outbox SET status = $3, last_error = $4, lease_until = NULL, updated_at = NOW()
           WHERE review_id = $1 AND photo_revision = $2`, [id, revision, status, errorMessage]
        );
        await client.query(
          'UPDATE review_photo_moderation SET photo_email_status = $2, photo_email_error = $3, updated_at = NOW() WHERE review_id = $1',
          [id, status, errorMessage]
        );
        return { skip: true, emailStatus: status, emailError: errorMessage, photoStatus: 'rejected' };
      }
      const token = emailToken(config, outbox);
      await client.query(
        `INSERT INTO review_photo_email_tokens (review_id, photo_revision, token_hash)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [id, revision, hashPhotoToken(token)]
      );
      const attemptId = crypto.randomUUID();
      await client.query(
        `UPDATE review_photo_email_outbox SET status = 'sending', attempts = attempts + 1,
             attempt_id = $2, lease_until = NOW() + INTERVAL '2 minutes', to_email = $3, last_error = NULL, updated_at = NOW()
         WHERE id = $1`, [outbox.id, attemptId, to]
      );
      await client.query(
        "UPDATE review_photo_moderation SET photo_email_status = 'sending', photo_email_error = NULL, updated_at = NOW() WHERE review_id = $1", [id]
      );
      return {
        outboxId: outbox.id, attemptId,
        message: rejectionMail(config, { reviewId: id, token, productName: row.product_name, reason: outbox.reason, to })
      };
    });
    if (claimed.skip) return claimed;

    let result, errorMessage = null;
    try { result = await sendMail(claimed.message, claimed.outboxId); }
    catch (error) { errorMessage = photoMailError(error); }
    const emailStatus = errorMessage ? 'failed' : 'sent';

    // Claim/commit before network I/O: a crash retains the stable token and an
    // expiring lease. A newer resubmission can safely cancel this outbox item.
    return transaction(async client => {
      const row = await readReview(client, id, true);
      const updated = await client.query(
        `UPDATE review_photo_email_outbox SET status = $3, last_error = $4, provider_message_id = $5,
             sent_at = CASE WHEN $3 = 'sent' THEN NOW() ELSE sent_at END, lease_until = NULL, updated_at = NOW()
         WHERE id = $1 AND attempt_id = $2 AND status = 'sending'
         RETURNING id`,
        [claimed.outboxId, claimed.attemptId, emailStatus, errorMessage, result?.id || null]
      );
      if (!updated.rows[0] || Number(row.photo_revision) !== revision || row.photo_status !== 'rejected') {
        return { emailStatus: row.photo_email_status, photoStatus: row.photo_status };
      }
      await client.query(
        `UPDATE review_photo_moderation SET photo_email_status = $2, photo_email_error = $3, updated_at = NOW()
         WHERE review_id = $1`, [id, emailStatus, errorMessage]
      );
      return { emailStatus, emailError: errorMessage, photoStatus: 'rejected' };
    });
  }

  async function reject(id, { revision, reason } = {}) {
    await ensureReady();
    validPhotoId(id); validRevision(revision);
    if (typeof reason !== 'string' || !reason.trim() || reason.trim().length > 1000) {
      throw photoError(400, '差し戻し理由を1〜1,000文字で入力してください。');
    }
    const cleanReason = reason.trim();
    const shouldSend = await transaction(async client => {
      const row = await readReview(client, id, true);
      sameRevision(row, revision);
      if (row.photo_status === 'rejected' && row.photo_rejection_reason === cleanReason) return true;
      if (row.photo_status !== 'pending' || Number(row.photo_awarded_points) !== 0) {
        throw photoError(409, '審査待ちの写真のみ差し戻せます。最新の状態を確認してください。');
      }
      await client.query(
        `UPDATE review_photo_moderation SET photo_status = 'rejected', photo_rejection_reason = $2,
             photo_reviewed_at = NOW(), photo_email_status = 'pending', photo_email_error = NULL, updated_at = NOW()
         WHERE review_id = $1`, [id, cleanReason]
      );
      await client.query(
        `INSERT INTO review_photo_email_outbox (review_id, photo_revision, reason, token_seed)
         VALUES ($1, $2, $3, $4) ON CONFLICT (review_id, photo_revision) DO NOTHING`,
        [id, revision, cleanReason, crypto.randomBytes(32).toString('base64url')]
      );
      return true;
    });
    const delivery = shouldSend ? await deliverRejection(id, revision) : {};
    return {
      ok: true, points: 0, ...delivery,
      message: delivery.emailStatus === 'sent'
        ? '写真を差し戻し、理由と再投稿リンクをメールで送信しました。ポイントは付与していません。'
        : '写真を差し戻しました。ポイントは付与していません。メールはまだ送信完了になっていません。'
    };
  }

  async function retryEmail(id, { revision } = {}) {
    await ensureReady();
    validPhotoId(id); validRevision(revision);
    const row = await readReview(pool, id);
    sameRevision(row, revision);
    if (row.photo_status !== 'rejected') throw photoError(409, '最新の差し戻し中の写真のみメールを再送できます。');
    const delivery = await deliverRejection(id, revision);
    return { ok: true, points: 0, ...delivery, message: delivery.emailStatus === 'sent' ? '差し戻しメールの送信を確認しました。' : 'メールはまだ送信完了になっていません。設定や送信状態をご確認ください。' };
  }

  return {
    ready, ensureReady, registerPending, get, resubmit, approve, reject, retryEmail, trustedEmail,
    publicOrigin: config.origin,
    config: () => ({ ok: true, emailConfigured: config.emailConfigured, provider: config.provider })
  };
}
