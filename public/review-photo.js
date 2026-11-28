(() => {
  'use strict';

  const MAX_IMAGE_BYTES = 10 * 1024 * 1024;
  const IMAGE_TYPES = new Set(['image/jpeg', 'image/png', 'image/webp', 'image/gif']);
  const card = document.getElementById('photo-review-card');
  const content = document.getElementById('photo-review-content');
  const form = document.getElementById('photo-resubmit-form');
  const fileInput = document.getElementById('photo-file');
  const submit = document.getElementById('photo-submit');
  const feedback = document.getElementById('photo-feedback');
  const retry = document.getElementById('photo-load-retry');
  let currentReview = null;
  let previewUrl = null;
  let submitting = false;
  let loading = false;
  let token = '';
  let reviewId = '';

  function setMessage(message, success = false) {
    feedback.textContent = message;
    feedback.className = `review-photo-feedback${success ? ' is-success' : ''}`;
  }

  function safeImage(value) {
    try {
      const url = new URL(value);
      return url.protocol === 'https:' && !url.username && !url.password ? url.href : '';
    } catch (_) { return ''; }
  }

  function saveToken(value) {
    token = value;
    try { sessionStorage.setItem(`libase.review-photo.${reviewId}`, token); } catch (_) {}
  }

  function readAccess() {
    const fragment = new URLSearchParams(location.hash.slice(1));
    reviewId = fragment.get('review') || new URLSearchParams(location.search).get('review') || '';
    const validId = /^\d{1,20}$/.test(reviewId);
    const fragmentToken = fragment.get('token');
    if (location.hash) {
      history.replaceState(null, '', validId ? `${location.pathname}?review=${encodeURIComponent(reviewId)}` : location.pathname);
    }
    if (!validId) return false;
    if (fragmentToken && /^[A-Za-z0-9_-]{32,256}$/.test(fragmentToken)) saveToken(fragmentToken);
    else if (fragmentToken) return false;
    else {
      try { token = sessionStorage.getItem(`libase.review-photo.${reviewId}`) || ''; } catch (_) {}
    }
    return /^[A-Za-z0-9_-]{32,256}$/.test(token);
  }

  function render(review) {
    currentReview = review;
    content.hidden = false;
    document.getElementById('photo-product-title').textContent = review.product_name || 'レビュー対象の商品';
    const state = review.photo_status;
    const labels = { pending: '写真を確認しています', rejected: '写真の再投稿をお願いします', approved: '写真を承認しました' };
    const descriptions = {
      pending: 'ご投稿いただいた写真を確認しています。承認後に1,000ポイントを付与します。現在の付与は0ポイントです。',
      rejected: '以下の箇所をご確認のうえ、写真を再投稿してください。今回はポイントを付与していません。',
      approved: `${Number(review.photo_awarded_points || 0).toLocaleString()}ポイントを付与しました。ご協力いただき、ありがとうございます。`
    };
    const status = document.getElementById('photo-status');
    status.textContent = labels[state] || '写真の確認状況を取得できませんでした';
    status.dataset.status = ['pending', 'rejected', 'approved'].includes(state) ? state : '';
    document.getElementById('photo-status-description').textContent = descriptions[state] || '時間をおいてから、もう一度ご確認ください。';
    const reason = String(review.photo_rejection_reason || '');
    document.getElementById('photo-rejection').hidden = state !== 'rejected' || !reason;
    document.getElementById('photo-rejection-reason').textContent = reason;
    const image = safeImage(review.image_url);
    document.getElementById('photo-current-figure').hidden = !image;
    if (image) document.getElementById('photo-current-image').src = image;
    else document.getElementById('photo-current-image').removeAttribute('src');
    form.hidden = state !== 'rejected';
  }

  async function jsonResponse(response) {
    let data;
    try { data = await response.json(); } catch (_) { throw new Error('通信を確認できませんでした。時間をおいて再度お試しください。'); }
    if (!response.ok || !data?.ok) {
      const error = new Error(response.status === 401 || response.status === 403
        ? 'このリンクは無効か、すでに使用されています。最新の差し戻しメールのリンクをご利用ください。写真を再投稿済みの場合は、審査完了までお待ちください。'
        : data?.message || '処理に失敗しました。時間をおいて再度お試しください。');
      error.status = response.status;
      throw error;
    }
    return data;
  }

  async function load() {
    if (loading || submitting) return;
    loading = true;
    retry.hidden = true;
    card.setAttribute('aria-busy', 'true');
    document.getElementById('photo-loading').hidden = false;
    setMessage('');
    try {
      const data = await jsonResponse(await fetch(`/review-photos/${encodeURIComponent(reviewId)}`, {
        credentials: 'omit',
        cache: 'no-store',
        headers: { Authorization: `Bearer ${token}` },
        referrerPolicy: 'no-referrer'
      }));
      if (!data.review || String(data.review.id) !== reviewId) throw new Error('写真の確認状況を取得できませんでした。');
      render(data.review);
    } catch (error) {
      content.hidden = true;
      setMessage(error.message);
      retry.hidden = [401, 403].includes(error.status);
    } finally {
      loading = false;
      card.setAttribute('aria-busy', 'false');
      document.getElementById('photo-loading').hidden = true;
    }
  }

  function validateFile(file) {
    if (!file) return '再投稿する写真を選択してください。';
    if (!IMAGE_TYPES.has(file.type)) return 'JPEG・PNG・WebP・GIF形式の写真を選択してください。';
    if (file.size <= 0 || file.size > MAX_IMAGE_BYTES) return '写真のファイルサイズは10MB以下にしてください。';
    return '';
  }

  function clearPreview() {
    if (previewUrl) URL.revokeObjectURL(previewUrl);
    previewUrl = null;
    document.getElementById('photo-selected-figure').hidden = true;
    document.getElementById('photo-selected-image').removeAttribute('src');
  }

  fileInput.addEventListener('change', () => {
    clearPreview();
    const file = fileInput.files?.[0];
    const error = validateFile(file);
    setMessage(file ? error : '');
    if (error) return;
    previewUrl = URL.createObjectURL(file);
    document.getElementById('photo-selected-image').src = previewUrl;
    document.getElementById('photo-selected-figure').hidden = false;
  });

  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (submitting || !currentReview || currentReview.photo_status !== 'rejected') return;
    const file = fileInput.files?.[0];
    const invalid = validateFile(file);
    if (invalid) { setMessage(invalid); fileInput.focus(); return; }
    const revision = Number(currentReview.photo_revision);
    if (!Number.isSafeInteger(revision) || revision < 1) { setMessage('写真の確認状況を読み直してから再投稿してください。'); return; }
    submitting = true;
    submit.disabled = fileInput.disabled = true;
    submit.textContent = '写真を送信しています…';
    form.setAttribute('aria-busy', 'true');
    setMessage('');
    try {
      const fileData = new FormData();
      fileData.append('file', file);
      const uploaded = await jsonResponse(await fetch('/upload', { method: 'POST', body: fileData, credentials: 'omit', referrerPolicy: 'no-referrer' }));
      const imageUrl = safeImage(uploaded.url);
      if (!imageUrl) throw new Error('写真を保存できませんでした。再度お試しください。');
      const result = await jsonResponse(await fetch(`/review-photos/${encodeURIComponent(reviewId)}/resubmit`, {
        method: 'POST',
        credentials: 'omit',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
        body: JSON.stringify({ imageUrl, revision }),
        referrerPolicy: 'no-referrer'
      }));
      if (typeof result.photoAccessToken === 'string' && /^[A-Za-z0-9_-]{32,256}$/.test(result.photoAccessToken)) saveToken(result.photoAccessToken);
      render(result.review || { ...currentReview, image_url: imageUrl, photo_status: 'pending', photo_revision: revision + 1, photo_rejection_reason: '', photo_awarded_points: 0, pending_points: 1000 });
      clearPreview();
      fileInput.value = '';
      setMessage('写真を再投稿しました。確認後、承認された場合に1,000ポイントを付与します。', true);
      document.getElementById('photo-status').scrollIntoView({ block: 'center', behavior: 'auto' });
    } catch (error) {
      setMessage(error.message);
      if (error.status === 409) retry.hidden = false;
      if ([401, 403].includes(error.status)) form.hidden = true;
    } finally {
      submitting = false;
      submit.disabled = fileInput.disabled = false;
      submit.textContent = '写真を再投稿する';
      form.setAttribute('aria-busy', 'false');
    }
  });

  retry.addEventListener('click', load);
  window.addEventListener('pagehide', clearPreview);
  if (readAccess()) load();
  else {
    card.setAttribute('aria-busy', 'false');
    document.getElementById('photo-loading').hidden = true;
    setMessage('写真の再投稿用リンクを確認できませんでした。差し戻しメールに記載されたリンクを開いてください。');
  }
})();
