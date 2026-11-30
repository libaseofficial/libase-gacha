const escape = value => String(value ?? '').replace(/[&<>"']/g, char =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[char]);

const css = `
*{box-sizing:border-box}body{margin:0;background:#faf7f2;color:#27221d;font:16px/1.65 system-ui,sans-serif}
main{max-width:680px;margin:auto;padding:36px 18px 56px}header{margin:0 0 22px}h1{font-size:1.65rem;line-height:1.4}
h2{font-size:1.15rem}a{color:#583d23}fieldset,section{min-width:0;background:#fff;border:1px solid #e3d8c8;
border-radius:12px;padding:15px;margin:0 0 15px}legend{font-weight:700;padding:0 5px}small{font-weight:400;color:#645548}
.survey-question h2{margin:0;line-height:1.45;overflow-wrap:anywhere}
.survey-question .question-note{display:block;margin:4px 0 9px}
label.choice{display:flex;gap:.55rem;align-items:flex-start;padding:7px;margin:2px 0;cursor:pointer}
.choice input{flex:none;margin:.3em 0 0}
.choice span{min-width:0;overflow-wrap:anywhere}input{accent-color:#76502d}
button,.button{display:inline-block;background:#624525;color:#fff;border:0;border-radius:8px;font:inherit;
font-weight:700;text-decoration:none;padding:12px 17px;cursor:pointer}select,input[type=text],textarea{font:inherit;
border:1px solid #9d8b77;border-radius:6px;padding:6px;background:white;color:inherit}textarea{width:100%}
.date{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin:9px 0}.date>span{min-width:8rem}
.notice{background:#fff0d9;padding:12px 14px;border-radius:8px}main.admin{max-width:930px}
table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:5px;border-bottom:1px solid #e3d8c8;overflow-wrap:anywhere}
summary{cursor:pointer;font-weight:bold}.options{display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px}
.options input{min-width:0;width:100%}.field-label{display:block;margin-bottom:8px}.field-label input{width:100%}
`;

function page(title, content, admin = false, lineMode = false) {
  return `<!doctype html><html lang="ja"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escape(title)} | LIBASE</title><style>${css}</style></head><body>
<main${admin ? ' class="admin"' : ''}><header>${lineMode ? '<span>LIBASE</span>' : '<a href="https://libase.shop/">LIBASE</a>'}<h1>${escape(title)}</h1></header>
${content}</main></body></html>`;
}

const hidden = (name, value) => `<input type="hidden" name="${name}" value="${escape(value)}">`;
const accountLink = '<a href="https://libase.shop/account">マイページへ</a>';

export function infoPage(title, message, action = accountLink, lineMode = false) {
  return page(title, `<p>${escape(message)}</p>${action ? `<p>${action}</p>` : ''}`, false, lineMode);
}

function dateSelect(name, max, stored, title) {
  const options = Array.from({ length: max }, (_, index) => {
    const value = String(index + 1).padStart(2, '0');
    return `<option value="${value}"${value === stored ? ' selected' : ''}>${index + 1}</option>`;
  }).join('');
  return `<select name="${name}" aria-label="${escape(title)}"><option value="">—</option>${options}</select>`;
}

function fields(question, answer) {
  if (question.type === 'dates') {
    return question.options.map(option => {
      const [month, day] = (answer?.[option.id] || '').split('-');
      return `<div class="date"><span>${escape(option.label)}</span>
<label>${dateSelect(`month-${option.id}`, 12, month, `${option.label}の月`)} 月</label>
<label>${dateSelect(`day-${option.id}`, 31, day, `${option.label}の日`)} 日</label></div>`;
    }).join('');
  }
  return question.options.map(option => `<label class="choice"><input type="${question.type === 'multiple' ? 'checkbox' : 'radio'}"
name="${question.id}" value="${option.id}"${answer?.includes(option.id) ? ' checked' : ''}
${question.required && question.type === 'single' ? ' required' : ''}><span>${escape(option.label)}</span></label>`).join('');
}

function submittedAnswer(question, submitted) {
  if (question.type === 'dates') return Object.fromEntries(question.options.map(({ id }) => {
    const month = submitted[`month-${id}`];
    const day = submitted[`day-${id}`];
    return [id, [month, day].map(value => typeof value === 'string' && /^\d{2}$/.test(value) ? value : '').join('-')];
  }));
  const answer = submitted[question.id];
  return Array.isArray(answer) ? answer : [answer];
}

export function surveyPage({ config, row, token, path, message, submitted, lineMode }) {
  const edit = Boolean(row);
  return page(edit ? 'アンケートの回答を編集' : 'LIBASE LINEアンケート', `
<p>${edit ? '好みやご予定が変わったら、いつでも回答を更新できます。' : '回答いただいた方に、7日間使える500円引きクーポンをLINEでお送りします。'}</p>
${message ? `<p class="notice" role="alert">${escape(message)}</p>` : ''}
${row?.synced_at === null ? '<p class="notice">回答は保存済みです。反映をもう一度試すには、下の保存ボタンを押してください。</p>' : ''}
<form action="${path}" method="post">${hidden('csrf', token)}${hidden('version', config.version)}
${config.questions.map(question => `<fieldset class="survey-question" aria-labelledby="question-${question.id}" aria-describedby="note-${question.id}">
<h2 id="question-${question.id}">${escape(question.label)}</h2>
<small class="question-note" id="note-${question.id}">${question.required ? '必須' : '任意'}${question.type === 'multiple' ? '・複数選択可' : ''}</small>
${fields(question, submitted ? submittedAnswer(question, submitted) : row?.answers?.[question.id])}</fieldset>`).join('')}
<p><small>回答はLIBASEからの商品提案に利用します。大切な日は月日のみ保存します。</small></p>
<button type="submit">${edit ? '回答を保存' : '回答を送信'}</button></form>${lineMode ? '' : `<p>${accountLink}</p>`}`, false, lineMode);
}

export function adminPage({ config, stats, token, message }) {
  const sections = config.questions.map(question => {
    // Two spare rows per save let operators add choices without changing stable IDs.
    const options = [...question.options, {}, {}].map((option, index) => ['id', 'label', 'tag'].map((name, column) =>
      `<input type="text" name="${question.id}-${index}-${name}" value="${escape(option[name])}"
      aria-label="${escape(question.label)} 選択肢${index + 1} ${['ID','表示名','タグ'][column]}"
      maxlength="${name === 'label' ? 100 : 32}">`).join('')).join('');
    return `<fieldset><legend>${escape(question.label)}</legend>
<label class="field-label">質問文 <input type="text" name="${question.id}-label" maxlength="100" value="${escape(question.label)}" required></label>
<div class="options"><strong>選択肢ID</strong><strong>表示名</strong><strong>タグの末尾</strong>${options}</div></fieldset>`;
  }).join('');
  return page('LINEアンケート管理', `
${message ? `<p class="notice" role="status">${escape(message)}</p>` : ''}
<section><h2>回答集計</h2><p>回答 ${stats.total}件 ／ クーポン配信処理に連携 ${stats.queued}件 ／ 同期待ち ${stats.pending}件</p>
<p><a href="/admin/survey/csv">回答データをCSVでダウンロード</a></p>
<details><summary>回答タグ別の件数</summary><table><thead><tr><th>タグ</th><th>人数</th></tr></thead><tbody>
${stats.tags.map(item => `<tr><td>${escape(item.tag)}</td><td>${item.total}</td></tr>`).join('')}</tbody></table></details></section>
<h2>質問・選択肢・タグの編集</h2>
<p>選択肢IDは既存回答との照合に使います。空欄行から選択肢を追加できます。IDは英小文字・数字・ハイフンで入力し、タグの末尾は同じ形式か空欄にしてください。設定変更は次回の回答・編集時に適用されます。</p>
<form action="/admin/survey" method="post">${hidden('csrf', token)}${hidden('version', config.version)}
${sections}<button type="submit">設定を保存</button></form>`, true);
}

export function csvLine(cells) {
  return cells.map(value => {
    const text = String(value ?? '');
    const safe = /^[\s\uFEFF]*[=+@-]|^[\t\r\n]/.test(text) ? "'" + text : text;
    return '"' + safe.replaceAll('"', '""') + '"';
  }).join(',') + '\r\n';
}
