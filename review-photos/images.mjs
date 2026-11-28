// Verified against this store's Shopify Files API. Review photos must be served
// by the merchant's own Files CDN, so an external uploader cannot change the
// contents of an approved image URL later. Historical/admin image URLs retain
// their existing validation; this rule is only for new customer photo uploads.
export const REVIEW_PHOTO_CDN_PREFIX = 'https://cdn.shopify.com/s/files/1/0937/7952/5936/files/';
const FILE_PATH = new URL(REVIEW_PHOTO_CDN_PREFIX).pathname;

export function normalizeReviewPhotoImageUrl(value) {
  if (value === null || value === undefined || value === '') return null;
  if (typeof value !== 'string') throw new Error('画像URLの形式が正しくありません。');
  const input = value.trim();
  if (!input) return null;
  const error = () => new Error('LIBASEの画像アップロード機能で登録した写真を選択してください。');
  let parsed;
  try { parsed = new URL(input); }
  catch (_) { throw error(); }
  // URL.port normalizes an explicit :443 to an empty string, so also inspect
  // the source authority to reject all explicit port syntax and userinfo.
  const authority = /^https:\/\/([^/?#]+)/i.exec(input)?.[1] || '';
  if (parsed.protocol !== 'https:' || parsed.hostname !== 'cdn.shopify.com' ||
      parsed.username || parsed.password || parsed.port || authority.includes(':') ||
      authority.includes('@') || input.includes('\\') || parsed.hash ||
      !parsed.pathname.startsWith(FILE_PATH)) throw error();
  const filename = parsed.pathname.slice(FILE_PATH.length);
  let decoded;
  try { decoded = decodeURIComponent(filename); }
  catch (_) { throw error(); }
  if (!filename || filename.includes('/') || /[\\/\u0000-\u001f]/.test(decoded) || decoded === '.' || decoded === '..' || /%2f|%5c/i.test(decoded)) {
    throw error();
  }
  return parsed.href;
}
