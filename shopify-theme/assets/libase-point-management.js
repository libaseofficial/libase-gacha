(() => {
  'use strict';
  const config = window.LibasePointManagementConfig;
  if (!config || !config.customerId) return;
  const API = 'https://libase-gacha.onrender.com';
  const customerId = String(config.customerId);
  const messages = config.messages;
  const text = value => String(value ?? '').replace(/[&<>"']/g, character => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[character]);
  const message = (key, values = {}) => Object.entries(values).reduce((result, [name, value]) => result.replaceAll(`__${name.toUpperCase()}__`, String(value)), messages[key] || '');
  const imageUrl = value => {
    try { const url = new URL(String(value)); return url.protocol === 'https:' && !url.username && !url.password ? url.href : ''; } catch { return ''; }
  };
  const validId = value => /^\d+$/.test(String(value ?? '')) && String(value) !== '0';
  const validToken = value => typeof value === 'string' && /^[A-Za-z0-9_-]{32,128}$/.test(value);
  const storageKey = `libase:review-photos:${customerId}`;
  const memoryAccess = new Map();
  const photoReviews = new Map();
  let storageUnavailable = false;
  let storedDataDamaged = false;
  let main;
  let overlay;
  let modal;
  let currentProduct = null;
  let currentPhoto = null;
  let selectedRating = 0;
  let reviewableProducts = [];
  let history = [];
  let submitting = false;
  let dashboardNeedsRefresh = false;
  let previousFocus = null;
  let photoLoadId = 0;
  let announceFrame = 0;

  function announce(value) {
    const node = document.getElementById('pm-announcer');
    if (!node) return;
    cancelAnimationFrame(announceFrame);
    node.textContent = '';
    announceFrame = requestAnimationFrame(() => { node.textContent = value; });
  }

  function setError(value, input) {
    const node = document.getElementById('pm-form-error');
    if (!node) return;
    node.textContent = value || '';
    node.hidden = !value;
    modal.querySelectorAll('[aria-invalid="true"]').forEach(field => field.removeAttribute('aria-invalid'));
    if (input && value) input.setAttribute('aria-invalid', 'true');
  }

  function readAccess() {
    try {
      const stored = window.localStorage.getItem(storageKey);
      const entries = stored ? JSON.parse(stored) : [];
      if (!Array.isArray(entries)) throw new Error('Invalid saved entries');
      for (const item of entries) {
        if (!item || !validId(item.id) || !validToken(item.token)) { storedDataDamaged = true; continue; }
        const id = String(item.id);
        if (!memoryAccess.has(id)) memoryAccess.set(id, { id, token: item.token, productName: String(item.productName || '') });
      }
    } catch { storageUnavailable = true; }
    return [...memoryAccess.values()];
  }

  function rememberAccess(data, product) {
    if (!validId(data.reviewId) || !validToken(data.photoAccessToken)) return false;
    const id = String(data.reviewId);
    readAccess();
    memoryAccess.set(id, { id, token: data.photoAccessToken, productName: String(product?.productName || '') });
    try { window.localStorage.setItem(storageKey, JSON.stringify([...memoryAccess.values()])); }
    catch { storageUnavailable = true; }
    return true;
  }

  async function request(url, options = {}, fallback = messages.requestFailed, timeoutMs = 45000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const response = await fetch(url, { ...options, signal: controller.signal, cache: 'no-store' });
      let data;
      try { data = await response.json(); } catch { throw new Error(fallback); }
      if (!response.ok || data.ok === false) {
        const error = new Error(typeof data.message === 'string' ? data.message : fallback);
        error.status = response.status;
        throw error;
      }
      return data;
    } catch (error) {
      if (error.name === 'AbortError') throw new Error(messages.networkError);
      throw error;
    } finally { clearTimeout(timer); }
  }

  function validatePhoto(file, required = false) {
    if (!file) return required ? messages.photoRequired : '';
    if (!['image/jpeg', 'image/png', 'image/webp', 'image/gif'].includes(file.type)) return messages.photoType;
    if (file.size <= 0 || file.size > 10 * 1024 * 1024) return messages.photoSize;
    return '';
  }

  async function uploadPhoto(file) {
    const form = new FormData();
    form.append('file', file);
    const data = await request(`${API}/upload`, { method: 'POST', body: form }, messages.uploadFailed, 120000);
    const url = imageUrl(data.url);
    if (!url) throw new Error(messages.uploadFailed);
    return url;
  }

  function showModal(html) {
    previousFocus = document.activeElement;
    document.getElementById('pm-modal-content').innerHTML = html;
    setError('');
    overlay.style.display = 'flex';
    overlay.removeAttribute('aria-hidden');
    const focus = modal.querySelector('input, textarea, [data-pm-rating], [data-pm-done]');
    if (focus) focus.focus();
  }

  function closeModal() {
    if (submitting) return;
    overlay.style.display = 'none';
    overlay.setAttribute('aria-hidden', 'true');
    currentProduct = null;
    currentPhoto = null;
    if (dashboardNeedsRefresh) {
      dashboardNeedsRefresh = false;
      main.focus({ preventScroll: true });
      loadDashboard();
    } else if (previousFocus?.isConnected) previousFocus.focus();
    else main.focus({ preventScroll: true });
  }

  function setBusy(busy) {
    submitting = busy;
    modal.setAttribute('aria-busy', String(busy));
    modal.querySelectorAll('button, input, textarea').forEach(control => { control.disabled = busy; });
  }

  function submitLabel() {
    return document.getElementById('review-image')?.files?.[0]
      ? messages.submitPhoto
      : message('submit', { points: '500' });
  }

  function updateSubmitLabel() {
    const button = document.getElementById('review-submit-btn');
    if (button && !submitting) button.textContent = submitLabel();
  }

  function openReview(product) {
    currentProduct = product;
    currentPhoto = null;
    selectedRating = 0;
    showModal(`
      <h2 class="pm-modal-title" id="pm-modal-title">${text(messages.writeReview)}</h2>
      <p class="pm-modal-product">${text(product.productName)}</p>
      <form id="pm-review-form">
        <fieldset class="pm-rating-group">
          <legend class="pm-form-label">${text(messages.rating)}</legend>
          <div class="pm-stars">
            ${[1, 2, 3, 4, 5].map(value => `<button type="button" class="pm-star" data-pm-rating="${value}" aria-label="${text(message('ratingLabel', { rating: value }))}" aria-pressed="false">★</button>`).join('')}
          </div>
        </fieldset>
        <label class="pm-form-label" for="review-nickname">${text(messages.nickname)}</label>
        <input class="pm-form-input" id="review-nickname" type="text" maxlength="100" autocomplete="nickname">
        <label class="pm-form-label" for="review-title">${text(messages.titleOptional)}</label>
        <input class="pm-form-input" id="review-title" type="text" maxlength="200">
        <label class="pm-form-label" for="review-body">${text(messages.bodyLabel)}</label>
        <textarea class="pm-form-textarea" id="review-body" required maxlength="5000" aria-describedby="pm-form-error"></textarea>
        <label class="pm-form-label" for="review-image">${text(messages.photoOptional)}</label>
        <input class="pm-form-input" id="review-image" type="file" accept="image/jpeg,image/png,image/webp,image/gif" aria-describedby="pm-photo-guidance pm-form-error">
        <div class="pm-review-point-note" id="pm-photo-guidance">
          <p>${text(messages.photoNote)}</p>
          <p>${text(messages.criteriaNote)}</p>
          <p>${text(messages.fileHint)}</p>
        </div>
        <button class="pm-submit-btn" id="review-submit-btn" type="submit">${text(message('submit', { points: '500' }))}</button>
      </form>`);
  }

  function showSuccess(data, isResubmit, hadPhoto, savedAccess = false) {
    const pending = data.photoStatus === 'pending';
    const points = Number(data.points);
    let detail = isResubmit ? messages.resubmitted : pending ? messages.photoSubmitted : messages.submitted;
    if (!pending && Number.isFinite(points) && points > 0) detail += `\n${message('awarded', { points: points.toLocaleString() })}`;
    if (pending || isResubmit) detail += `\n${messages.emailNote}`;
    if (pending && (!savedAccess || storageUnavailable)) detail += `\n${messages.storageWarning}`;
    if (hadPhoto && !pending && points === 0) detail += `\n${messages.noAwardConfirmed}`;
    document.getElementById('pm-modal-content').innerHTML = `
      <div class="pm-review-success">
        <h2 class="pm-review-success-title" id="pm-modal-title">${text(messages.thankYou)}</h2>
        <p class="pm-review-success-text pm-preserve-lines">${text(detail)}</p>
        <button class="pm-submit-btn" type="button" data-pm-done>${text(messages.close)}</button>
      </div>`;
    document.querySelector('[data-pm-done]')?.focus();
    announce(pending || isResubmit ? messages.pendingNotice : messages.submitted);
    dashboardNeedsRefresh = true;
  }

  async function submitReview(event) {
    event.preventDefault();
    if (submitting || !currentProduct) return;
    if (!selectedRating) { setError(messages.ratingRequired); return; }
    const bodyInput = document.getElementById('review-body');
    const body = bodyInput.value.trim();
    if (!body) { setError(messages.bodyRequired, bodyInput); return; }
    const fileInput = document.getElementById('review-image');
    const file = fileInput.files?.[0] || null;
    const photoError = validatePhoto(file);
    if (photoError) { setError(photoError, fileInput); return; }
    const product = currentProduct;
    const payload = {
      customerId,
      productId: product.productId,
      productName: product.productName,
      authorName: document.getElementById('review-nickname').value.trim() || messages.anonymous,
      email: config.customerEmail || null,
      rating: selectedRating,
      title: document.getElementById('review-title').value.trim(),
      body,
      imageUrl: null
    };
    if (validId(product.purchaseId)) payload.purchaseId = String(product.purchaseId);
    setError('');
    setBusy(true);
    document.getElementById('review-submit-btn').textContent = messages.submitting;
    try {
      if (file) payload.imageUrl = await uploadPhoto(file);
      const data = await request(`${API}/reviews`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
      const saved = data.photoStatus === 'pending' ? rememberAccess(data, product) : false;
      setBusy(false);
      showSuccess(data, false, Boolean(file), saved);
    } catch (error) {
      setBusy(false);
      updateSubmitLabel();
      setError(error.message || messages.networkError);
    }
  }

  async function fetchPhoto(record) {
    const data = await request(`${API}/review-photos/${encodeURIComponent(record.id)}`, { headers: { Authorization: `Bearer ${record.token}` } }, messages.photoLoadFailed, 20000);
    const review = data.review;
    if (!review || String(review.id) !== record.id || !['pending', 'approved', 'rejected'].includes(review.photo_status)) throw new Error(messages.photoLoadFailed);
    photoReviews.set(record.id, review);
    return review;
  }

  async function renderPhotoReviews() {
    const target = document.getElementById('pm-photo-reviews');
    if (!target) return;
    const loadId = ++photoLoadId;
    const access = readAccess().reverse();
    const statusMap = { pending: messages.statusPending, approved: messages.statusApproved, rejected: messages.statusRejected };
    target.hidden = false;
    target.setAttribute('aria-busy', 'true');
    target.innerHTML = `<h2 class="pm-section-title">${text(messages.photoReviewsTitle)}</h2><p class="pm-review-point-note">${text(messages.loading)}</p>`;
    const results = await Promise.all(access.map(async record => {
      try { return { record, review: await fetchPhoto(record) }; }
      catch { return { record, error: true }; }
    }));
    if (loadId !== photoLoadId || !target.isConnected) return;
    target.innerHTML = `
      <h2 class="pm-section-title">${text(messages.photoReviewsTitle)}</h2>
      <p class="pm-review-point-note">${text(messages.photoHistoryNote)}</p>
      ${storageUnavailable || storedDataDamaged ? `<p class="pm-photo-alert">${text(messages.storageWarning)}</p>` : ''}
      ${access.length === 0 ? `<p class="pm-photo-empty">${text(messages.photoHistoryEmpty)}</p>` : ''}
      <div class="pm-photo-list">${results.map(({ record, review, error }) => {
        if (error) return `<article class="pm-photo-card"><h3>${text(record.productName || messages.photoReview)}</h3><p class="pm-photo-alert">${text(messages.photoLoadFailed)}</p></article>`;
        const photo = imageUrl(review.image_url);
        const awardedPoints = Number(review.photo_awarded_points);
        const awardMessage = review.photo_status === 'approved' && Number.isFinite(awardedPoints) && awardedPoints > 0
          ? message('awarded', { points: awardedPoints.toLocaleString() })
          : messages.pendingNotice;
        return `<article class="pm-photo-card">
          <div class="pm-photo-card-top">${photo ? `<img src="${text(photo)}" alt="${text(messages.submittedPhoto)}" width="72" height="72" loading="lazy" referrerpolicy="no-referrer">` : ''}
            <div><h3>${text(review.product_name || record.productName || messages.photoReview)}</h3><span class="pm-photo-status pm-photo-status-${review.photo_status}">${text(statusMap[review.photo_status])}</span></div>
          </div>
          <p class="pm-photo-points">${text(awardMessage)}</p>
          ${review.photo_status === 'rejected' ? `
            <p class="pm-photo-reason-title">${text(messages.rejectionReason)}</p>
            <p class="pm-photo-reason pm-preserve-lines">${text(review.photo_rejection_reason || messages.rejectionReasonFallback)}</p>
            <button type="button" class="pm-review-btn" data-pm-resubmit="${text(record.id)}">${text(messages.resubmitButton)}</button>` : ''}
        </article>`;
      }).join('')}</div>
      <button type="button" class="pm-photo-refresh" data-pm-refresh>${text(messages.refresh)}</button>`;
    target.removeAttribute('aria-busy');
  }

  async function openResubmit(id) {
    const record = memoryAccess.get(String(id));
    if (!record || submitting) return;
    let review = photoReviews.get(record.id);
    if (!review || review.photo_status !== 'rejected') return;
    currentPhoto = { record, review };
    currentProduct = null;
    showModal(`
      <h2 class="pm-modal-title" id="pm-modal-title">${text(messages.resubmitTitle)}</h2>
      <p class="pm-modal-product">${text(review.product_name || record.productName)}</p>
      <p class="pm-photo-reason-title">${text(messages.rejectionReason)}</p>
      <p class="pm-photo-reason pm-preserve-lines">${text(review.photo_rejection_reason || messages.rejectionReasonFallback)}</p>
      <form id="pm-photo-form">
        <label class="pm-form-label" for="review-replacement-image">${text(messages.replacementPhoto)}</label>
        <input class="pm-form-input" id="review-replacement-image" type="file" accept="image/jpeg,image/png,image/webp,image/gif" required aria-describedby="pm-replacement-guidance pm-form-error">
        <div class="pm-review-point-note" id="pm-replacement-guidance"><p>${text(messages.resubmitNote)}</p><p>${text(messages.fileHint)}</p></div>
        <button type="submit" class="pm-submit-btn" id="pm-photo-submit">${text(messages.resubmitButton)}</button>
      </form>`);
  }

  async function resubmitPhoto(event) {
    event.preventDefault();
    if (submitting || !currentPhoto) return;
    const input = document.getElementById('review-replacement-image');
    const file = input.files?.[0] || null;
    const photoError = validatePhoto(file, true);
    if (photoError) { setError(photoError, input); return; }
    const { record, review } = currentPhoto;
    setError('');
    setBusy(true);
    document.getElementById('pm-photo-submit').textContent = messages.submitting;
    try {
      const uploadedUrl = await uploadPhoto(file);
      const data = await request(`${API}/review-photos/${encodeURIComponent(record.id)}/resubmit`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${record.token}` },
        body: JSON.stringify({ imageUrl: uploadedUrl, revision: Number(review.photo_revision) })
      }, messages.resubmitFailed);
      photoReviews.delete(record.id);
      setBusy(false);
      showSuccess({ ...data, photoStatus: 'pending', points: 0 }, true, true, true);
    } catch (error) {
      setBusy(false);
      document.getElementById('pm-photo-submit').textContent = messages.resubmitButton;
      setError(error.message || messages.networkError);
      if (error.status === 409) renderPhotoReviews();
    }
  }

  async function loadDashboard() {
    main.setAttribute('aria-busy', 'true');
    const suffix = encodeURIComponent(customerId);
    const [pointsRes, historyRes, gachaCountRes, ordersRes] = await Promise.all([
      request(`${API}/my-points?customerId=${suffix}`).catch(() => ({})),
      request(`${API}/history?customerId=${suffix}`).catch(() => ({})),
      request(`${API}/gacha-count?customerId=${suffix}`).catch(() => ({})),
      request(`${API}/my-orders?customerId=${suffix}`).catch(() => ({}))
    ]);
    const points = pointsRes.ok && Number.isFinite(Number(pointsRes.points)) ? Number(pointsRes.points) : 0;
    history = historyRes.ok && Array.isArray(historyRes.history) ? historyRes.history : [];
    const gachaCount = gachaCountRes.ok && Number.isFinite(Number(gachaCountRes.count)) ? Number(gachaCountRes.count) : 0;
    reviewableProducts = ordersRes.ok && Array.isArray(ordersRes.products) ? ordersRes.products : [];
    main.innerHTML = `
      <div class="pm-point-card">
        <p class="pm-point-label">現在のポイント残高</p>
        <div style="display:flex;align-items:baseline;gap:8px;"><div class="pm-point-value">${points.toLocaleString()}</div><p class="pm-point-unit">ポイント</p></div>
        <p class="pm-point-note">1回のガチャで 500pt 消費</p>
      </div>
      <button class="pm-gacha-btn" type="button" data-pm-gacha>ガチャを回す</button>
      <div class="pm-info-grid">
        <div class="pm-info-card"><p class="pm-info-card-label">ガチャ回数</p><div class="pm-info-card-value">${gachaCount}<span class="pm-info-card-unit"> 回</span></div></div>
        <div class="pm-info-card"><p class="pm-info-card-label">次のガチャまで</p><div class="pm-info-card-value" style="font-size:${points >= 500 ? '16px' : '20px'};color:${points >= 500 ? '#27ae60' : '#111'};">${points >= 500 ? '今すぐ回せる！' : (500 - points) + '<span class="pm-info-card-unit">pt</span>'}</div></div>
      </div>
      ${reviewableProducts.length ? `<div class="pm-review-section">
        <p class="pm-section-title">レビューでポイントGET<span class="pm-review-point-badge">${text(messages.badge)}</span></p>
        <p class="pm-review-point-note">${text(messages.summary)}</p>
        <div class="pm-product-list">${reviewableProducts.map((product, index) => `<div class="pm-product-item">
          ${imageUrl(product.imageUrl) ? `<img src="${text(imageUrl(product.imageUrl))}" alt="" width="48" height="48" style="object-fit:cover;border-radius:8px;flex-shrink:0;">` : ''}
          <span class="pm-product-name">${text(product.productName)}</span><button class="pm-review-btn" type="button" data-pm-review="${index}">${text(messages.writeReview)}</button>
        </div>`).join('')}</div>
      </div>` : ''}
      <section class="pm-review-section" id="pm-photo-reviews" hidden></section>
      <p class="pm-section-title" style="margin-top:28px;">ガチャ履歴</p>
      <div class="pm-history-list">${history.length === 0 ? '<div class="pm-empty">まだガチャ履歴がありません</div>' : history.map((entry, index) => {
        const date = new Date(entry.created_at);
        const dateText = Number.isNaN(date.getTime()) ? '' : `${date.getFullYear()}/${date.getMonth() + 1}/${date.getDate()}`;
        return `<div class="pm-history-item"><div style="display:flex;align-items:center;gap:12px;flex:1;min-width:0;">
          ${imageUrl(entry.image_url) ? `<img src="${text(imageUrl(entry.image_url))}" alt="" width="44" height="44" style="object-fit:contain;border-radius:8px;flex-shrink:0;">` : '<div style="width:44px;height:44px;background:#f0f0f0;border-radius:8px;flex-shrink:0;display:flex;align-items:center;justify-content:center;font-size:20px;">🎁</div>'}
          <div class="pm-history-left"><p class="pm-history-date">${dateText}</p><p class="pm-history-name">${text(entry.reward_name)}</p></div></div>
          ${entry.reward_code ? `<div class="pm-history-right"><p class="pm-history-code">${text(entry.reward_code)}</p><button class="pm-copy-btn" type="button" data-pm-copy="${index}">コピー</button></div>` : ''}
        </div>`;
      }).join('')}</div>
      <div class="pm-guide">
        <p class="pm-guide-title">ポイントの貯め方</p>
        <div class="pm-guide-item"><span class="pm-guide-dot"></span>お買い物で 100円につき 1pt 貯まります</div>
        <div class="pm-guide-item"><span class="pm-guide-dot"></span>${text(messages.textReward)}</div>
        <div class="pm-guide-item"><span class="pm-guide-dot"></span>${text(messages.imageReward)}</div>
        <div class="pm-guide-item"><span class="pm-guide-dot"></span>${text(messages.criteriaNote)}</div>
        <div class="pm-guide-item"><span class="pm-guide-dot"></span>500pt でガチャ1回チャレンジできます</div>
      </div>`;
    main.removeAttribute('aria-busy');
    renderPhotoReviews();
  }

  function init() {
    main = document.getElementById('pm-main');
    overlay = document.getElementById('pm-modal-overlay');
    modal = overlay?.querySelector('.pm-modal');
    if (!main || !modal) return;
    main.addEventListener('click', event => {
      const button = event.target.closest('button');
      if (!button || !main.contains(button)) return;
      if (button.hasAttribute('data-pm-review')) {
        const product = reviewableProducts[Number(button.dataset.pmReview)];
        if (product) openReview(product);
      }
      if (button.hasAttribute('data-pm-resubmit')) openResubmit(button.dataset.pmResubmit);
      if (button.hasAttribute('data-pm-refresh')) { renderPhotoReviews(); announce(messages.refreshing); }
      if (button.hasAttribute('data-pm-gacha')) window.location.href = '/pages/gacha';
      if (button.hasAttribute('data-pm-copy')) {
        const code = history[Number(button.dataset.pmCopy)]?.reward_code;
        if (code && navigator.clipboard) navigator.clipboard.writeText(String(code)).then(() => { button.textContent = '✓'; }).catch(() => announce(messages.copyFailed));
      }
    });
    overlay.addEventListener('click', event => {
      if (event.target === overlay) closeModal();
      const button = event.target.closest('button');
      if (!button) return;
      if (button.hasAttribute('data-pm-close') || button.hasAttribute('data-pm-done')) closeModal();
      if (button.hasAttribute('data-pm-rating') && !submitting) {
        selectedRating = Number(button.dataset.pmRating);
        modal.querySelectorAll('[data-pm-rating]').forEach(star => {
          star.classList.toggle('active', Number(star.dataset.pmRating) <= selectedRating);
          star.setAttribute('aria-pressed', String(Number(star.dataset.pmRating) === selectedRating));
        });
      }
    });
    overlay.addEventListener('change', event => { if (event.target.id === 'review-image') updateSubmitLabel(); });
    overlay.addEventListener('submit', event => {
      if (event.target.id === 'pm-review-form') submitReview(event);
      if (event.target.id === 'pm-photo-form') resubmitPhoto(event);
    });
    overlay.addEventListener('keydown', event => {
      if (event.key === 'Escape') { event.preventDefault(); closeModal(); }
      if (event.key !== 'Tab') return;
      const controls = [...modal.querySelectorAll('button:not([disabled]), input:not([disabled]), textarea:not([disabled]), a[href]')];
      if (!controls.length) { event.preventDefault(); return; }
      if (event.shiftKey && document.activeElement === controls[0]) { event.preventDefault(); controls.at(-1).focus(); }
      if (!event.shiftKey && document.activeElement === controls.at(-1)) { event.preventDefault(); controls[0].focus(); }
    });
    loadDashboard();
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init, { once: true });
  else init();
})();
