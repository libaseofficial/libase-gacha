-- New photos are moderated independently from the review text's publication.
-- Deliberately DO NOT backfill: historical reviews already received their award.
-- Safe to run repeatedly; the application runs this migration before photo APIs.
BEGIN;
SELECT pg_advisory_xact_lock(20261128, 1000);

CREATE TABLE IF NOT EXISTS public.review_photo_moderation (
  review_id INTEGER PRIMARY KEY REFERENCES public.reviews(id) ON DELETE CASCADE,
  photo_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (photo_status IN ('pending', 'approved', 'rejected')),
  photo_revision INTEGER NOT NULL DEFAULT 1 CHECK (photo_revision > 0),
  photo_rejection_reason TEXT,
  photo_submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  photo_reviewed_at TIMESTAMPTZ,
  photo_awarded_points INTEGER NOT NULL DEFAULT 0 CHECK (photo_awarded_points IN (0, 1000)),
  photo_awarded_at TIMESTAMPTZ,
  photo_point_log_id BIGINT,
  access_token_hash TEXT NOT NULL UNIQUE CHECK (length(access_token_hash) = 64),
  photo_email_status TEXT NOT NULL DEFAULT 'not_required'
    CHECK (photo_email_status IN ('not_required', 'pending', 'sending', 'sent', 'failed')),
  photo_email_error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK ((photo_status = 'approved' AND photo_awarded_points = 1000 AND photo_awarded_at IS NOT NULL)
      OR (photo_status <> 'approved' AND photo_awarded_points = 0 AND photo_awarded_at IS NULL)),
  CHECK (photo_status <> 'rejected' OR (photo_rejection_reason IS NOT NULL AND length(trim(photo_rejection_reason)) > 0))
);

CREATE INDEX IF NOT EXISTS review_photo_moderation_queue_idx
  ON public.review_photo_moderation(photo_status, photo_submitted_at);

-- Only hashes of capability tokens are stored. Email tokens are scoped to a
-- revision; the original browser token remains valid for that review.
CREATE TABLE IF NOT EXISTS public.review_photo_email_tokens (
  review_id INTEGER NOT NULL REFERENCES public.review_photo_moderation(review_id) ON DELETE CASCADE,
  photo_revision INTEGER NOT NULL CHECK (photo_revision > 0),
  token_hash TEXT NOT NULL CHECK (length(token_hash) = 64),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (review_id, photo_revision, token_hash)
);

CREATE TABLE IF NOT EXISTS public.review_photo_email_outbox (
  id BIGSERIAL PRIMARY KEY,
  review_id INTEGER NOT NULL REFERENCES public.review_photo_moderation(review_id) ON DELETE CASCADE,
  photo_revision INTEGER NOT NULL CHECK (photo_revision > 0),
  reason TEXT NOT NULL,
  -- This is random public salt, not a token. A server-side secret is needed to
  -- derive the stable email token, so retries never invalidate an earlier email.
  token_seed TEXT NOT NULL,
  to_email TEXT,
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'sending', 'sent', 'failed', 'cancelled')),
  attempts INTEGER NOT NULL DEFAULT 0,
  attempt_id TEXT,
  lease_until TIMESTAMPTZ,
  last_error TEXT,
  provider_message_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  sent_at TIMESTAMPTZ,
  UNIQUE (review_id, photo_revision)
);

COMMIT;
