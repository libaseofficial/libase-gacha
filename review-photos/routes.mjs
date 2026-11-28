export function createPhotoAdminOriginGuard({ allowedOrigin = 'https://libase-gacha.onrender.com' } = {}) {
  return (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    if (req.get('origin') !== allowedOrigin || !req.is('application/json')) {
      return res.status(403).json({ ok: false, message: '管理画面から操作し直してください。' });
    }
    next();
  };
}

function bearerToken(req) {
  const match = /^Bearer ([A-Za-z0-9_-]{43})$/.exec(req.get('authorization') || '');
  return match?.[1] || '';
}

export function registerReviewPhotoRoutes(app, { service, adminAuth, originGuard }) {
  const noStore = (_req, res, next) => {
    res.set({ 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff' });
    next();
  };
  const handler = callback => async (req, res) => {
    try { res.json(await callback(req)); }
    catch (error) {
      if (!error.status) console.error('Review photo operation failed; no customer data was logged.');
      res.status(error.status || 503).json({ ok: false, message: error.status ? error.message : '処理に失敗しました。状態を確認してから再度お試しください。' });
    }
  };
  app.get('/review-photos/:id', noStore, handler(req => service.get(req.params.id, bearerToken(req))));
  app.post('/review-photos/:id/resubmit', noStore, handler(req => service.resubmit(req.params.id, bearerToken(req), req.body)));
  app.get('/admin/api/review-photos/config', adminAuth, noStore, handler(async () => {
    await service.ensureReady();
    return service.config();
  }));
  app.post('/admin/api/reviews/:id/photo-approve', adminAuth, noStore, originGuard, handler(req => service.approve(req.params.id, req.body)));
  app.post('/admin/api/reviews/:id/photo-reject', adminAuth, noStore, originGuard, handler(req => service.reject(req.params.id, req.body)));
  app.post('/admin/api/reviews/:id/photo-email-retry', adminAuth, noStore, originGuard, handler(req => service.retryEmail(req.params.id, req.body)));
}
