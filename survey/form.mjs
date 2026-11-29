const choice = ([id, label]) => ({ id, label, tag: id === 'skip' ? '' : id });

export const questions = [
  ['gender', '性別を教えてください', 'single', false, [
    ['male', '男性'], ['female', '女性'], ['other', 'その他'], ['skip', '回答しない']]],
  ['occupation', '現在のご職業を教えてください', 'single', true, [
    ['middle-school', '中学生'], ['high-school', '高校生'], ['university', '大学生'],
    ['vocational', '専門学生'], ['working', '社会人'], ['other', 'その他']]],
  ['relationship', '恋人はいますか？', 'single', true, [
    ['yes', 'いる'], ['no', 'いない'], ['skip', '回答しない']]],
  ['purpose', 'どんな用途でアクセサリーを選びますか？', 'multiple', true, [
    ['self', '自分用'], ['partner-gift', '恋人へのプレゼント'], ['pair', 'ペアで着用'], ['other-gift', 'その他のギフト']]],
  ['accessory', '好きなアクセサリーを教えてください', 'multiple', true, [
    ['necklace', 'ネックレス'], ['ring', 'リング'], ['bracelet', 'ブレスレット'],
    ['earrings', 'ピアス'], ['watch', '時計'], ['other', 'その他']]],
  ['color', '好きなカラーを教えてください', 'multiple', true, [
    ['silver', 'シルバー'], ['gold', 'ゴールド'], ['black', 'ブラック'],
    ['pink-gold', 'ピンクゴールド'], ['any', 'こだわらない']]],
  ['budget', 'アクセサリーを選ぶときの予算を教えてください', 'single', true, [
    ['under-3000', '3,000円未満'], ['3000-4999', '3,000〜4,999円'], ['5000-9999', '5,000〜9,999円'],
    ['10000-plus', '10,000円以上']]],
  ['dates', '大切な日を教えてください', 'dates', false, [
    ['birthday', '自分の誕生日'], ['partner-birthday', '恋人の誕生日'], ['anniversary', '交際記念日']]]
].map(([id, label, type, required, options]) => ({ id, label, type, required, options: options.map(choice) }));

export const TAG_PREFIX = 'libase-survey:';
export const READY_TAG = 'libase-survey-coupon-ready';

export class SurveyError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export function readConfig(input) {
  if (!Array.isArray(input) || input.length !== questions.length) return null;
  const cleaned = [];
  const validLabel = label => typeof label === 'string' && label.trim() && label.length <= 100;
  for (const [index, entry] of input.entries()) {
    const original = questions[index];
    if (entry?.id !== original.id || !validLabel(entry.label) ||
        !Array.isArray(entry.options) || entry.options.length < 1 || entry.options.length > 20) return null;
    const ids = new Set();
    const tags = new Set();
    const options = [];
    for (const option of entry.options) {
      if (!option || typeof option.id !== 'string' || !/^[a-z0-9-]{1,32}$/.test(option.id) ||
          !validLabel(option.label) || ids.has(option.id) ||
          typeof option.tag !== 'string' || !/^[a-z0-9-]{0,32}$/.test(option.tag) ||
          (option.tag && tags.has(option.tag))) return null;
      ids.add(option.id);
      tags.add(option.tag);
      options.push({ id: option.id, label: option.label.trim(), tag: option.tag });
    }
    if (original.type === 'dates' && original.options.some(option => !ids.has(option.id))) return null;
    cleaned.push({ ...original, label: entry.label.trim(), options });
  }
  return cleaned;
}

export function readAnswers(config, body) {
  const answers = {};
  for (const question of config) {
    const invalid = () => { throw new SurveyError(400, `「${question.label}」の回答を確認してください。`); };
    if (question.type === 'dates') {
      const dates = {};
      for (const option of question.options) {
        const month = body[`month-${option.id}`] || '';
        const day = body[`day-${option.id}`] || '';
        if (!month && !day) continue;
        if (typeof month !== 'string' || typeof day !== 'string' ||
            !/^\d{2}$/.test(month) || !/^\d{2}$/.test(day) ||
            Number(month) < 1 || Number(month) > 12 || Number(day) < 1 ||
            Number(day) > new Date(Date.UTC(2000, Number(month), 0)).getUTCDate()) invalid();
        dates[option.id] = `${month}-${day}`;
      }
      answers[question.id] = dates;
      continue;
    }
    const raw = body[question.id];
    const selected = raw === undefined ? [] : Array.isArray(raw) ? raw : [raw];
    if ((question.required && selected.length === 0) ||
        (question.type === 'single' && selected.length > 1) ||
        new Set(selected).size !== selected.length ||
        selected.some(id => !question.options.some(option => option.id === id))) invalid();
    if (question.id === 'color' && selected.includes('any') && selected.length > 1) invalid();
    answers[question.id] = selected;
  }
  return answers;
}

export function tagsFor(config, answers) {
  return config.flatMap(question => question.options
    .filter(option => option.tag && (question.type === 'dates'
      ? Boolean(answers[question.id][option.id])
      : answers[question.id].includes(option.id)))
    .map(option => `${TAG_PREFIX}${question.id}:${option.tag}`));
}
