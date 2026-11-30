CREATE TABLE IF NOT EXISTS libase_survey_forms (
  shop text PRIMARY KEY,
  version integer NOT NULL DEFAULT 1,
  questions jsonb NOT NULL
);
ALTER TABLE libase_survey_forms ENABLE ROW LEVEL SECURITY;

-- Refresh the original budget prompt in saved forms without changing answer IDs.
UPDATE libase_survey_forms AS form
SET questions = (
  SELECT jsonb_agg(
    CASE WHEN question->>'id' = 'budget'
      AND question->>'label' = 'アクセサリーを選ぶときの予算を教えてください'
      THEN jsonb_set(question, '{label}', to_jsonb('プレゼントを選ぶときの予算を教えてください'::text))
      ELSE question
    END ORDER BY position
  )
  FROM jsonb_array_elements(form.questions) WITH ORDINALITY AS entries(question, position)
)
WHERE form.questions @> '[{"id":"budget","label":"アクセサリーを選ぶときの予算を教えてください"}]'::jsonb;

CREATE TABLE IF NOT EXISTS libase_survey_responses (
  shop text NOT NULL,
  customer_id text NOT NULL,
  form_version integer NOT NULL,
  answers jsonb NOT NULL,
  desired_tags text[] NOT NULL,
  coupon_code text NOT NULL UNIQUE,
  first_answered_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  coupon_started_at timestamptz,
  coupon_queued boolean NOT NULL DEFAULT false,
  synced_at timestamptz,
  PRIMARY KEY (shop, customer_id)
);
ALTER TABLE libase_survey_responses ADD COLUMN IF NOT EXISTS last_retry_at timestamptz;
ALTER TABLE libase_survey_responses ENABLE ROW LEVEL SECURITY;
