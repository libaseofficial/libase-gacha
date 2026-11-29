import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { questions, readAnswers, SurveyError, tagsFor } from './form.mjs';

const schema = readFileSync(new URL('./schema.sql', import.meta.url), 'utf8');

export function surveyStore(pool, shop) {
  let ready;
  async function query(sql, values = []) {
    ready ??= pool.query(schema).catch(error => { ready = null; throw error; });
    await ready;
    return pool.query(sql, values);
  }
  const form = async () => (await query(
    'SELECT version, questions FROM libase_survey_forms WHERE shop=$1', [shop]
  )).rows[0] || { version: 1, questions };

  return {
    form: () => form(),
    async updateForm(version, nextQuestions) {
      const result = await query(`INSERT INTO libase_survey_forms (shop,version,questions)
        SELECT $1,2,$3::jsonb WHERE $2::integer=1
        ON CONFLICT (shop) DO UPDATE
        SET version=libase_survey_forms.version+1, questions=excluded.questions
        WHERE libase_survey_forms.version=$2
        RETURNING version`, [shop, version, JSON.stringify(nextQuestions)]);
      if (result.rows.length) return;
      const updated = await query(`UPDATE libase_survey_forms
        SET version=version+1, questions=$3::jsonb WHERE shop=$1 AND version=$2 RETURNING version`,
      [shop, version, JSON.stringify(nextQuestions)]);
      if (!updated.rows.length) throw new SurveyError(409, '別の管理者が更新しました。再読み込みしてから保存してください。');
    },
    async get(customerId) {
      return (await query('SELECT * FROM libase_survey_responses WHERE shop=$1 AND customer_id=$2',
        [shop, customerId])).rows[0];
    },
    async save(customerId, version, body, { firstOnly = false } = {}) {
      const config = await form();
      if (String(config.version) !== version) throw new SurveyError(409, '質問が更新されました。最新のフォームから回答してください。');
      const answers = readAnswers(config.questions, body);
      const tags = tagsFor(config.questions, answers);
      const code = 'LS' + randomBytes(12).toString('hex').toUpperCase();
      const result = await query(`INSERT INTO libase_survey_responses
        (shop,customer_id,form_version,answers,desired_tags,coupon_code)
        VALUES ($1,$2,$3,$4,$5,$6)
        ON CONFLICT (shop,customer_id) ${firstOnly ? 'DO NOTHING' : `DO UPDATE SET
        form_version=excluded.form_version, answers=excluded.answers, desired_tags=excluded.desired_tags,
        updated_at=now(), synced_at=null`} RETURNING customer_id`,
      [shop, customerId, config.version, answers, tags, code]);
      if (firstOnly && !result.rows.length) throw new SurveyError(409, 'このアンケートは回答済みです。');
    },
    async sync(customerId, shopify, retry = false) {
      // Commit the start date before contacting Shopify, so retries keep the same code and expiry.
      await query(`UPDATE libase_survey_responses SET coupon_started_at=now()
        WHERE shop=$1 AND customer_id=$2 AND coupon_started_at IS NULL`, [shop, customerId]);
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await client.query("SET LOCAL lock_timeout = '5s'");
        const { rows: [row] } = await client.query(`SELECT * FROM libase_survey_responses
          WHERE shop=$1 AND customer_id=$2 FOR UPDATE`, [shop, customerId]);
        if (!row || (retry && row.synced_at)) {
          await client.query('COMMIT');
          return;
        }
        const current = await shopify.tags(customerId);
        if (!current.includes('line')) throw new SurveyError(403, 'マイページでLINE連携を確認してください。');
        await shopify.syncTags(customerId, current, row.desired_tags);
        if (!row.coupon_queued) await shopify.queueCoupon(row);
        await client.query(`UPDATE libase_survey_responses SET coupon_queued=true, synced_at=now()
          WHERE shop=$1 AND customer_id=$2`, [shop, customerId]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => {});
        throw error;
      } finally {
        client.release();
      }
    },
    async pending() {
      return (await query(`SELECT customer_id FROM libase_survey_responses
        WHERE shop=$1 AND synced_at IS NULL AND (coupon_queued OR
          coalesce(coupon_started_at, first_answered_at) > now() - interval '7 days')
        ORDER BY last_retry_at NULLS FIRST, updated_at LIMIT 10`, [shop])).rows;
    },
    async markRetry(customerId) {
      await query('UPDATE libase_survey_responses SET last_retry_at=now() WHERE shop=$1 AND customer_id=$2',
        [shop, customerId]);
    },
    async stats() {
      const [summary, choices] = await Promise.all([
        query(`SELECT count(*) AS total, count(*) FILTER (WHERE coupon_queued) AS queued,
          count(*) FILTER (WHERE synced_at IS NULL) AS pending
          FROM libase_survey_responses WHERE shop=$1`, [shop]),
        query(`SELECT tag, count(*) AS total FROM libase_survey_responses
          CROSS JOIN LATERAL unnest(desired_tags) AS tag
          WHERE shop=$1 GROUP BY tag ORDER BY tag`, [shop])
      ]);
      return { ...summary.rows[0], tags: choices.rows };
    },
    async exportPage(after) {
      return (await query(`SELECT customer_id, form_version, answers, desired_tags,
        first_answered_at, updated_at, coupon_queued, synced_at
        FROM libase_survey_responses WHERE shop=$1 AND customer_id>$2 ORDER BY customer_id LIMIT 500`,
      [shop, after])).rows;
    },
    async remove(customerId) {
      const { rows: [table] } = await pool.query("SELECT to_regclass('libase_survey_responses') AS name");
      if (table.name) {
        await pool.query('DELETE FROM libase_survey_responses WHERE shop=$1 AND customer_id=$2', [shop, customerId]);
      }
    }
  };
}
