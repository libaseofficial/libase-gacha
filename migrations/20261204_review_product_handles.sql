-- Keep the original purchase/review identity separate from an editable listing
-- handle. A null override preserves every existing review's current placement.
BEGIN;
SELECT pg_advisory_xact_lock(20261204, 1000);

ALTER TABLE public.reviews
  ADD COLUMN IF NOT EXISTS product_handle TEXT;

CREATE INDEX IF NOT EXISTS reviews_listing_product_idx
  ON public.reviews ((COALESCE(product_handle, product_id)))
  WHERE status = 'published';

COMMIT;
