(() => {
  'use strict';

  const table = document.getElementById('reviews-table');
  const filter = document.getElementById('photo-review-filter');
  const feedback = document.getElementById('photo-review-feedback');
  const dialog = document.getElementById('photo-reject-dialog');
  const rejectForm = document.getElementById('photo-reject-form');
  const busy = new Set();
  let loadSequence = 0;
  let rejecting = null;
  let emailConfigured = null;

  const escape = value => String(value ?? '').replace(/[&<>"']/g, character => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  })[character]);

  function safeImage(value) {
    try {
      const url = new URL(value);
      return url.protocol === 'https:' && !url.username && !url.password ? url.href : '';
    } catch (_) {
      return '';
    }
  }

  function productLink(review) {
    const handle = String(review.product_id || '');
    const name = escape(review.product_name || handle || '商品');
    return /^[a-z0-9][a-z0-9_-]*$/i.test(handle) && !/^\d+$/.test(handle)
      ? `<a class="review-product-link" href="https://libase.shop/products/${encodeURIComponent(handle)}" target="_blank" rel="noopener noreferrer">${name}</a>`
      : name;
  }

  function setFeedback(message, kind = '') {
    feedback.textContent = message;
    feedback.className = `photo-review-message${kind ? ` is-${kind}` : ''}`;
  }

  function emailLabel(review) {
    const state = review.photo_email_status;
    if (state === 'sent') return '<p class="photo-review-note">差し戻しメール：送信済み</p>';
    if (review.photo_status !== 'rejected') return '';
    const label = state === 'sending' ? '送信処理中' : state === 'failed' ? '送信失敗' : '未送信';
    return `<p class="photo-review-note">差し戻しメール：${label}</p>` +
      (review.photo_email_error ? `<p class="photo-review-note">${escape(review.photo_email_error)}</p>` : '') +
      (state === 'sending' ? '<p class="photo-review-note">処理が続く場合は、少し待ってから再試行してください。</p>' : '') +
      `<button type="button" class="btn btn-edit photo-review-retry" data-review-action="retry"${busy.has(String(review.id)) || emailConfigured === false ? ' disabled' : ''}>${state === 'sending' ? '送信状況を確認・再試行' : 'メールを再送'}</button>`;
  }

  function photoStatus(review) {
    const state = review.photo_status;
    if (!['pending', 'rejected', 'approved'].includes(state)) {
      return review.image_url
        ? '<span class="photo-review-badge legacy">写真審査の対象外</span><p class="photo-review-note">旧データ・管理画面追加分など。ポイントの追加付与はありません。</p>'
        : '<span class="photo-review-note">写真なし</span>';
    }
    const labels = { pending: '審査待ち', rejected: '差し戻し', approved: '承認済み' };
    const awarded = Number(review.photo_awarded_points) || 0;
    const points = state === 'approved'
      ? `${awarded.toLocaleString()}pt 付与済み`
      : state === 'rejected' ? 'ポイント付与なし（0pt）' : '付与待ち 1,000pt（現在0pt）';
    const revision = Math.max(1, Number(review.photo_revision) || 1);
    const submitted = review.photo_submitted_at ? `<p class="photo-review-note">写真受付：${escape(formatDate(review.photo_submitted_at))}${revision > 1 ? `（再投稿 ${revision - 1} 回）` : ''}</p>` : '';
    const reason = state === 'rejected' && review.photo_rejection_reason
      ? `<p class="photo-review-reason"><strong>確認箇所</strong><br>${escape(review.photo_rejection_reason)}</p>` : '';
    return `<span class="photo-review-badge ${state}">${labels[state]}</span><p class="photo-review-note">${points}</p>${submitted}${reason}${emailLabel(review)}`;
  }

  function render() {
    const reviews = allReviewsData.filter(review => filter.value === 'all' || review.photo_status === filter.value);
    const pendingCount = allReviewsData.filter(review => review.photo_status === 'pending').length;
    document.getElementById('photo-review-count').textContent = `表示 ${reviews.length} 件 ／ 写真の審査待ち ${pendingCount} 件`;
    if (!reviews.length) {
      table.innerHTML = '<tr><td colspan="9" style="padding:28px;text-align:center;color:#666;">該当するレビューはありません。</td></tr>';
      return;
    }
    table.innerHTML = reviews.map(review => {
      const id = escape(review.id);
      const image = safeImage(review.image_url);
      const disabled = busy.has(String(review.id)) ? ' disabled' : '';
      const status = review.status === 'published' ? 'published' : 'hidden';
      const photo = image ? `<a class="photo-review-photo" href="${escape(image)}" target="_blank" rel="noopener noreferrer"><img src="${escape(image)}" alt="投稿された商品の写真" loading="lazy" referrerpolicy="no-referrer" width="96" height="96"><span>写真を拡大</span></a>` : '';
      return `<tr data-review-id="${id}">
        <td style="white-space:nowrap;">${escape(formatDate(review.created_at))}</td>
        <td><div>${escape(review.author_name || '匿名')}</div><div class="photo-review-note">${escape(review.email || '')}</div></td>
        <td>${productLink(review)}<p class="photo-review-note">${review.review_order_name ? `購入：${escape(review.review_order_name)}` : '旧データ'}</p></td>
        <td><span class="stars">${starsHtml(review.rating)}</span></td>
        <td>${review.title ? `<strong>${escape(review.title)}</strong>` : ''}<div class="review-body">${escape(review.body || '')}</div>${photo}</td>
        <td><span class="${review.reply ? 'reply-text' : 'photo-review-note'}">${review.reply ? '返信済み' : '未返信'}</span></td>
        <td><span class="badge-${status}">${status === 'published' ? '公開中' : '非公開'}</span></td>
        <td>${photoStatus(review)}</td>
        <td>
          ${review.photo_status === 'pending' ? `<div class="photo-review-actions"><button type="button" class="btn btn-primary" data-review-action="approve"${disabled}>写真を承認・1,000pt付与</button><button type="button" class="btn btn-edit" data-review-action="reject"${disabled}>写真を差し戻す</button></div>` : ''}
          <div class="photo-review-actions">
            <button type="button" class="btn btn-edit" data-review-action="edit"${disabled}>編集</button>
            <button type="button" class="btn btn-reply" data-review-action="reply"${disabled}>返信</button>
            <button type="button" class="btn ${status === 'published' ? 'btn-hide' : 'btn-show'}" data-review-action="status"${disabled}>${status === 'published' ? '本文を非公開' : '本文を公開'}</button>
            <button type="button" class="btn btn-danger" data-review-action="delete"${disabled}>削除</button>
          </div>
          ${review.photo_status === 'pending' ? '<p class="photo-review-note">写真承認と本文の公開は別の操作です。</p>' : ''}
        </td>
      </tr>`;
    }).join('');
  }

  async function readJson(response) {
    let data;
    try { data = await response.json(); } catch (_) { throw new Error('サーバーから正しい応答を取得できませんでした。'); }
    if (!response.ok || data?.ok === false) {
      const error = new Error(data?.message || '処理に失敗しました。画面を更新して再度お試しください。');
      error.status = response.status;
      throw error;
    }
    return data;
  }

  async function load() {
    const sequence = ++loadSequence;
    try {
      const response = await fetch('/admin/api/reviews', { credentials: 'same-origin', cache: 'no-store' });
      const reviews = await readJson(response);
      if (!Array.isArray(reviews)) throw new Error('レビューを取得できませんでした。');
      if (sequence !== loadSequence) return;
      allReviewsData = reviews;
      render();
    } catch (error) {
      if (sequence !== loadSequence) return;
      setFeedback(error.message, 'error');
    }
    try {
      const config = await readJson(await fetch('/admin/api/review-photos/config', { credentials: 'same-origin', cache: 'no-store' }));
      if (sequence !== loadSequence) return;
      emailConfigured = Boolean(config.emailConfigured);
      const node = document.getElementById('photo-email-config');
      node.textContent = emailConfigured ? '' : '差し戻しメールの送信設定が未完了です。差し戻しは保存できますが、メールは未送信になります。送信設定後に「メールを再送」を押してください。';
      node.className = `photo-review-message${emailConfigured ? '' : ' is-warning'}`;
      render();
    } catch (_) {
      if (sequence !== loadSequence) return;
      emailConfigured = null;
      const node = document.getElementById('photo-email-config');
      node.textContent = 'メール送信設定を確認できませんでした。「更新」で再度確認してください。';
      node.className = 'photo-review-message is-warning';
    }
  }

  async function postReviewAction(review, action, extra = {}) {
    return readJson(await fetch(`/admin/api/reviews/${encodeURIComponent(review.id)}/photo-${action}`, {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ revision: Number(review.photo_revision), ...extra })
    }));
  }

  async function perform(review, action, extra = {}) {
    const key = String(review.id);
    if (busy.has(key)) return null;
    busy.add(key);
    render();
    try {
      const result = await postReviewAction(review, action, extra);
      if (action === 'approve') {
        setFeedback(Number(result.points) > 0 ? '写真を承認し、1,000ポイントを付与しました。' : 'この写真は承認済みです。ポイントの追加付与はありません。', 'success');
      } else if (result.emailStatus === 'sending') {
        setFeedback('差し戻しメールは送信処理中です。少し待ってから「送信状況を確認・再試行」を押してください。', 'warning');
      } else {
        const sent = result.emailStatus === 'sent';
        setFeedback(sent
          ? (action === 'reject' ? '写真を差し戻し、理由と再投稿用リンクをメールで送りました。ポイント付与はありません。' : '差し戻しメールを送りました。')
          : (action === 'reject' ? '写真の差し戻しを保存しました。メールはまだ送信できていません。送信設定・エラー内容を確認して再送してください。' : 'メールはまだ送信できていません。送信設定・エラー内容を確認してください。'), sent ? 'success' : 'warning');
      }
      return result;
    } catch (error) {
      setFeedback(error.message, 'error');
      if (rejecting && action === 'reject') document.getElementById('photo-reject-error').textContent = error.message;
      return null;
    } finally {
      busy.delete(key);
      await load();
    }
  }

  function openReject(review) {
    rejecting = { ...review };
    document.getElementById('photo-reject-product').textContent = review.product_name || 'レビューの写真';
    document.getElementById('photo-reject-reason').value = '';
    document.getElementById('photo-reject-preset').value = '';
    document.getElementById('photo-reject-error').textContent = '';
    dialog.showModal();
    document.getElementById('photo-reject-reason').focus();
  }

  table.addEventListener('click', async event => {
    const button = event.target.closest('button[data-review-action]');
    if (!button || button.disabled) return;
    const id = button.closest('[data-review-id]')?.dataset.reviewId;
    const review = allReviewsData.find(item => String(item.id) === id);
    if (!review || busy.has(id)) return;
    switch (button.dataset.reviewAction) {
      case 'approve':
        if (review.photo_status === 'pending') await perform(review, 'approve');
        break;
      case 'reject':
        if (review.photo_status === 'pending') openReject(review);
        break;
      case 'retry':
        if (review.photo_status === 'rejected') await perform(review, 'email-retry');
        break;
      case 'edit': openReviewEdit(review.id); break;
      case 'reply': openReply(review.id, review.author_name || '匿名', review.rating, review.body || '', review.reply || ''); break;
      case 'status': await toggleStatus(review.id, review.status === 'published' ? 'hidden' : 'published'); break;
      case 'delete': await deleteReview(review.id); break;
    }
  });

  rejectForm.addEventListener('submit', async event => {
    event.preventDefault();
    if (!rejecting) return;
    const reason = document.getElementById('photo-reject-reason').value.trim();
    const submit = document.getElementById('photo-reject-submit');
    const cancel = document.getElementById('photo-reject-cancel');
    if (submit.disabled) return;
    if (!reason) {
      document.getElementById('photo-reject-error').textContent = '確認箇所と再投稿のお願いを入力してください。';
      document.getElementById('photo-reject-reason').focus();
      return;
    }
    if (reason.length > 1000) {
      document.getElementById('photo-reject-error').textContent = '確認箇所と再投稿のお願いは1,000文字以内で入力してください。';
      document.getElementById('photo-reject-reason').focus();
      return;
    }
    submit.disabled = cancel.disabled = true;
    submit.textContent = '処理中…';
    try {
      const result = await perform(rejecting, 'reject', { reason });
      if (result) dialog.close();
    } finally {
      submit.disabled = cancel.disabled = false;
      submit.textContent = '差し戻してメール通知';
    }
  });

  dialog.addEventListener('cancel', event => {
    if (rejecting && busy.has(String(rejecting.id))) event.preventDefault();
  });
  dialog.addEventListener('close', () => { rejecting = null; });
  document.getElementById('photo-reject-cancel').addEventListener('click', () => dialog.close());
  document.getElementById('photo-reject-preset').addEventListener('change', event => {
    if (event.target.value) {
      document.getElementById('photo-reject-reason').value = event.target.value;
      document.getElementById('photo-reject-reason').focus();
    }
  });
  filter.addEventListener('change', render);
  document.getElementById('photo-review-refresh').addEventListener('click', () => { setFeedback(''); load(); });
  window.LibasePhotoReviewAdmin = { load };
})();
