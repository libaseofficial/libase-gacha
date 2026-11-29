import { CREATE_DISCOUNT } from '../lp/operations.mjs';
import { READY_TAG, TAG_PREFIX } from './form.mjs';

export const COUPON_MS = 7 * 24 * 60 * 60 * 1000;

export function surveyShopify({ shop, getAccessToken, fetcher = fetch }) {
  async function execute(query, variables) {
    const token = await getAccessToken();
    if (!token) throw new Error('Survey Shopify token is unavailable');
    const response = await fetcher(`https://${shop}/admin/api/2026-07/graphql.json`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Shopify-Access-Token': token },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(8000)
    });
    const result = await response.json();
    if (!response.ok || result.errors?.length || !result.data) {
      const codes = result.errors?.map(error => error.extensions?.code).filter(Boolean) || [];
      throw new Error(`Survey Shopify ${response.status} ${query.split(/\s+/)[1]} ${codes.join(',')}`);
    }
    return result.data;
  }

  function requireSuccess(result) {
    if (!result || result.userErrors?.length) {
      throw new Error(`Survey Shopify mutation failed: ${result?.userErrors?.map(error =>
        [error.code, ...(error.field || [])].filter(Boolean).join('.')).join(',') || 'missing payload'}`);
    }
    return result;
  }

  const gid = customerId => `gid://shopify/Customer/${customerId}`;

  async function tags(customerId) {
    const { customer } = await execute('query SurveyCustomer($id: ID!) { customer(id: $id) { tags } }', {
      id: gid(customerId)
    });
    return customer?.tags || [];
  }

  async function changeTags(action, customerId, values) {
    if (!values.length) return;
    const data = await execute(`mutation SurveyTags($id: ID!, $tags: [String!]!) {
      ${action}(id: $id, tags: $tags) { userErrors { field message } }
    }`, { id: gid(customerId), tags: values });
    requireSuccess(data[action]);
  }

  const lineValue = customer =>
    customer?.tags.includes('line') && /^U[0-9a-f]{32}$/i.test(customer.line?.value || '')
      ? customer.line.value : null;

  return {
    tags,
    async lineForCustomer(customerId) {
      const { customer } = await execute(`query SurveyLinkedLine($id: ID!) {
        customer(id: $id) { tags line: metafield(namespace: "socialplus", key: "line") { value } }
      }`, { id: gid(customerId) });
      return lineValue(customer);
    },
    async customerForLine(subject) {
      let cursor = null;
      let match = null;
      do {
        const { customers } = await execute(`query SurveyLinkedCustomers($cursor: String) {
          customers(first: 250, after: $cursor, query: "tag:line") {
            nodes { id tags line: metafield(namespace: "socialplus", key: "line") { value } }
            pageInfo { hasNextPage endCursor }
          }
        }`, { cursor });
        for (const customer of customers.nodes) {
          if (lineValue(customer) !== subject) continue;
          if (match) throw new Error('Multiple Shopify customers are linked to this LINE account');
          match = customer.id.match(/^gid:\/\/shopify\/Customer\/(\d+)$/)?.[1];
          if (!match) throw new Error('LINE matched a customer with an invalid Shopify ID');
        }
        cursor = customers.pageInfo.hasNextPage ? customers.pageInfo.endCursor : null;
      } while (cursor);
      return match;
    },
    async syncTags(customerId, current, desired) {
      await changeTags('tagsRemove', customerId, current.filter(tag => tag.startsWith(TAG_PREFIX) && !desired.includes(tag)));
      await changeTags('tagsAdd', customerId, desired.filter(tag => !current.includes(tag)));
    },
    async queueCoupon(row) {
      const id = gid(row.customer_id);
      const start = new Date(row.coupon_started_at);
      const expires = new Date(start.getTime() + COUPON_MS);
      if (expires <= new Date()) throw new Error('Survey coupon issuance expired');
      const { codeDiscountNodeByCode: existing } = await execute(
        'query SurveyDiscount($code: String!) { codeDiscountNodeByCode(code: $code) { id } }',
        { code: row.coupon_code }
      );
      if (!existing) {
        const { discountCodeBasicCreate: result } = await execute(CREATE_DISCOUNT, {
          input: {
            title: 'LIBASE LINEアンケート 500円引き',
            code: row.coupon_code,
            startsAt: start.toISOString(),
            endsAt: expires.toISOString(),
            context: { customers: { add: [id] } },
            usageLimit: 1,
            appliesOncePerCustomer: true,
            customerGets: { value: { discountAmount: { amount: "500", appliesOnEachItem: false } }, items: { all: true } },
            combinesWith: { orderDiscounts: false, productDiscounts: false, shippingDiscounts: false }
          }
        });
        requireSuccess(result);
        if (!result.codeDiscountNode?.id) throw new Error('Survey Shopify discount ID is missing');
      }
      const { metafieldsSet: metafields } = await execute(`mutation SurveyCouponDetails($fields: [MetafieldsSetInput!]!) {
        metafieldsSet(metafields: $fields) { userErrors { field message code } }
      }`, { fields: [
        { ownerId: id, namespace: 'libase', key: 'survey_coupon', type: 'single_line_text_field', value: row.coupon_code },
        { ownerId: id, namespace: 'libase', key: 'survey_coupon_expires', type: 'date_time', value: expires.toISOString() }
      ] });
      requireSuccess(metafields);
      // A previous call may already have added the tag before the database commit failed.
      if (!(await tags(row.customer_id)).includes(READY_TAG)) await changeTags('tagsAdd', row.customer_id, [READY_TAG]);
    }
  };
}
