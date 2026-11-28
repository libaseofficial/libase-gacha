import crypto from 'node:crypto';

const DEFAULT_ORIGIN = 'https://libase-gacha.onrender.com';

export function loadPhotoMailConfig(env = process.env) {
  const from = String(env.REVIEW_MAIL_FROM || '').trim();
  const fromValid = from.length <= 254 && !/[\r\n]/.test(from) && /[^\s<>@]+@[^\s<>@]+\.[^\s<>@]+/.test(from);
  const smtpPort = Number(env.SMTP_PORT || 587);
  let provider = null;
  if (fromValid && env.RESEND_API_KEY) provider = 'resend';
  else if (fromValid && env.SMTP_HOST && env.SMTP_USER && env.SMTP_PASS && Number.isInteger(smtpPort) && smtpPort > 0 && smtpPort <= 65535) provider = 'smtp';

  let origin = DEFAULT_ORIGIN;
  if (env.REVIEW_PUBLIC_ORIGIN) {
    const parsed = new URL(env.REVIEW_PUBLIC_ORIGIN);
    if (parsed.protocol !== 'https:' || parsed.username || parsed.password || parsed.pathname !== '/' || parsed.search || parsed.hash) {
      throw new Error('REVIEW_PUBLIC_ORIGIN must be a plain HTTPS origin.');
    }
    origin = parsed.origin;
  }
  return {
    emailConfigured: Boolean(provider), provider, from, origin,
    resendKey: env.RESEND_API_KEY || '',
    smtp: {
      host: env.SMTP_HOST || '', port: smtpPort,
      secure: env.SMTP_SECURE ? env.SMTP_SECURE === 'true' : smtpPort === 465,
      user: env.SMTP_USER || '', pass: env.SMTP_PASS || ''
    },
    tokenSecret: env.REVIEW_PHOTO_TOKEN_SECRET || env.RESEND_API_KEY || env.SMTP_PASS || ''
  };
}

export function validRecipient(value) {
  if (typeof value !== 'string') return null;
  const email = value.trim();
  return email.length <= 254 && /^[^\s<>@,;]+@[^\s<>@,;]+\.[^\s<>@,;]+$/.test(email) ? email : null;
}

export function emailToken(config, outbox) {
  if (!config.tokenSecret) throw new Error('Mail token signing secret is unavailable.');
  return crypto.createHmac('sha256', config.tokenSecret)
    .update(`libase-review-photo:v1:${outbox.review_id}:${outbox.photo_revision}:${outbox.token_seed}`)
    .digest('base64url');
}

export function rejectionMail(config, { reviewId, token, productName, reason, to }) {
  const link = `${config.origin}/review-photo.html#review=${encodeURIComponent(reviewId)}&token=${encodeURIComponent(token)}`;
  return {
    from: config.from,
    to,
    subject: '【LIBASE】レビュー写真の再投稿のお願い',
    text: [
      'LIBASEをご利用いただき、ありがとうございます。',
      'お寄せいただいたレビュー写真を確認し、以下の点について再投稿をお願いしております。',
      '',
      `対象商品：${productName || 'ご購入商品'}`,
      '',
      '【確認・修正をお願いしたい点】',
      reason,
      '',
      '今回の写真についてはポイントを付与しておりません（0ポイント）。',
      '対象商品が確認できる写真を以下のページから再投稿してください。',
      '再投稿された写真を確認し、承認後に1,000ポイントを付与いたします。',
      '',
      link,
      '',
      '※このリンクは写真の確認・再投稿専用です。他の方へ共有しないでください。',
      '※レビューの評価の高低や感想の内容は、写真のポイント審査には影響しません。',
      '',
      'LIBASE（リベース）'
    ].join('\n')
  };
}

export function photoMailError(error) {
  if (error?.publicMessage) return error.publicMessage;
  if (error?.name === 'TimeoutError' || error?.name === 'AbortError') {
    return 'メール送信の応答が時間内に届きませんでした。再送時も同じ再投稿リンクを使用します。';
  }
  const code = typeof error?.code === 'string' && /^[A-Z0-9_]{1,30}$/.test(error.code) ? ` (${error.code})` : '';
  return `メールを送信できませんでした。接続・認証・送信元の設定をご確認ください${code}。`;
}

export function createPhotoMailer(config, { fetchImpl = globalThis.fetch, smtpFactory } = {}) {
  let smtpTransport;
  return async function send(message, outboxId) {
    if (!config.emailConfigured) {
      const error = new Error('Mail is not configured.');
      error.publicMessage = 'メール送信設定が未設定のため、まだ送信されていません。設定後に再送してください。';
      throw error;
    }
    if (config.provider === 'resend') {
      const payload = { from: message.from, to: [message.to], subject: message.subject, text: message.text };
      // Same persisted outbox + same payload => same key, including after an
      // ambiguous timeout. A rotated sender/recipient/secret gets a new key.
      const digest = crypto.createHash('sha256').update(JSON.stringify(payload)).digest('hex').slice(0, 32);
      const response = await fetchImpl('https://api.resend.com/emails', {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${config.resendKey}`,
          'Content-Type': 'application/json',
          'Idempotency-Key': `review-photo-${outboxId}-${digest}`
        },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(15000)
      });
      if (!response.ok) {
        const error = new Error('Resend rejected the request.');
        error.publicMessage = `メール送信サービスがリクエストを受け付けませんでした (HTTP ${response.status})。設定を確認して再送してください。`;
        throw error;
      }
      const result = await response.json();
      if (!result?.id) throw new Error('Mail provider did not return a receipt.');
      return { id: String(result.id) };
    }
    if (!smtpTransport) {
      const factory = smtpFactory || (await import('nodemailer')).default.createTransport;
      smtpTransport = factory({
        host: config.smtp.host, port: config.smtp.port, secure: config.smtp.secure,
        requireTLS: !config.smtp.secure,
        auth: { user: config.smtp.user, pass: config.smtp.pass },
        connectionTimeout: 10000, greetingTimeout: 10000, socketTimeout: 15000,
        tls: { minVersion: 'TLSv1.2' }
      });
    }
    const receipt = await smtpTransport.sendMail({
      ...message,
      // Stable Message-ID is useful to mail clients when SMTP delivery was
      // accepted but the acknowledgement was lost. SMTP cannot guarantee dedup.
      messageId: `<review-photo-${outboxId}-${crypto.createHash('sha256').update(message.text).digest('hex').slice(0, 24)}@libase.shop>`
    });
    if (!receipt?.accepted?.some(value => String(value).toLowerCase() === message.to.toLowerCase())) {
      throw new Error('SMTP server did not accept the recipient.');
    }
    return { id: String(receipt.messageId || '') };
  };
}
