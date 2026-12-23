const {topics}=require('./data.cjs');
const esc=s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
function render(rows){
  const idx=i=>String(i+1).padStart(2,'0');
  const title=i=>idx(i)+'　'+esc(topics[i].title);
  return `<!doctype html><html lang="ja"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>回答状況 ｜ LIBASE</title>
<style>
*{box-sizing:border-box}body{background:#f7f6f3;color:#312e28;margin:0;font:14px/1.65 'Hiragino Kaku Gothic ProN',sans-serif}main{margin:4vh auto;padding:0 4%;max-width:1390px}
header{display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid #dcd6ce;padding:12px 0}
header strong{font:25px Georgia;letter-spacing:.2em}header span{color:#72543c;font-size:12px}
h1{font-size:26px;margin:30px 0 2px}p{margin:5px 0 21px;color:#645d55}
form{display:flex;flex-wrap:wrap;align-items:end;gap:12px;padding:18px 0}label{display:grid;gap:4px;font-size:12px;max-width:100%}
button,select,input{font:inherit;font-size:14px;border:1px solid #cdc5bb;padding:8px 10px;background:white;border-radius:6px;min-height:42px;color:inherit;max-width:100%;min-width:0}button{cursor:pointer}output{padding:7px 0 7px 5px;color:#754f36}
section{overflow:auto;max-height:58vh;background:#fff;border:1px solid #e5dfd8;border-radius:8px}table{border-collapse:separate;border-spacing:0;width:100%;text-align:center;font-size:13px}
th,td{padding:12px 8px;white-space:nowrap;border-bottom:1px solid #ebe6df}thead th{background:#eee9e2;position:sticky;top:0;font-weight:500}th:first-child{position:sticky;left:0}thead th:first-child{z-index:1}tbody th{background:white;font:13px Menlo,monospace;letter-spacing:.02em}td b{padding:4px 6px;border-radius:5px;color:#276454;background:#e9f5ed;font-size:12px;font-weight:500}td span{color:#766e67;font-size:12px}
h2{font-size:16px;margin:25px 0 10px}.key{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:9px 24px;margin-bottom:24px}.key div{font-size:13px}small{color:#6d645a}
</style></head><body><main><header><strong>LIBASE</strong><span>管理者限定 ｜ 再読み込みで更新</span></header>
<h1>みんなのアンケート　回答状況</h1><p>LINEで本人確認が済んだ利用者だけを表示します。管理用番号はこのアンケート専用です。</p>
<form><label>テーマ<select id="topic"><option value="">すべてのテーマ</option>${topics.map((t,i)=>`<option value="${i}">${title(i)}</option>`).join('')}</select></label>
<label>回答状況<select id="state"><option value="">すべて</option><option value="1">回答済み</option><option value="0">未回答</option></select></label>
<label>管理用番号<input autocomplete="off" type="search" id="code" placeholder="番号の一部でも検索可"></label>
<button type="reset">条件をクリア</button><output aria-live="polite"></output></form>
<section><table><thead><tr><th>管理用番号</th><th>共通プロフィール</th><th>回答数</th>${topics.map((t,i)=>`<th title="${title(i)}">${idx(i)}</th>`).join('')}</tr></thead><tbody>
${rows.map(r=>`<tr data-states="${r.completed.map(Number).join('')}"><th>${esc(r.code)}</th><td>${r.registered?'登録済み':'未登録'}</td><td>${r.completed.filter(Boolean).length} / ${topics.length}</td>${r.completed.map(done=>done?'<td><b>回答済み</b></td>':'<td><span>未回答</span></td>').join('')}</tr>`).join('')}
</tbody></table></section>
<h2>テーマ番号</h2><div class="key">${topics.map((t,i)=>`<div>${title(i)}</div>`).join('')}</div>
<small>全テーマで絞り込むと、条件に合うテーマが1件以上ある人が表示されます。<br>公式LINEの友だち一覧、氏名、プロフィールの内容、個人の選択肢は表示しません。</small>
<script>
const $=selector=>document.querySelector(selector),rows=Array.from(document.querySelectorAll('tbody tr'));
function filter(){let n=0;const i=$('#topic').value,v=$('#state').value,q=$('#code').value.trim().toUpperCase();
for(const r of rows){const s=r.dataset.states;r.hidden=!(r.cells[0].textContent.includes(q)&&(!v||(i===''?s.includes(v):s[i]===v)));if(!r.hidden)n++}
$('output').textContent=n+'人 / '+rows.length+'人'}
$('form').oninput=filter;$('form').onsubmit=e=>e.preventDefault();$('form').onreset=()=>setTimeout(filter,0);filter();
</script></main></body></html>`;
}
module.exports={render};
