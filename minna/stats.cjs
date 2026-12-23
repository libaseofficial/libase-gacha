const data = require('./data.cjs');
  const keys = Object.keys(data.fields);
  const empty = () => Array.from({length:3}, () => [0,0,0,0]);
  const total = cells => cells.reduce((sum, c) => sum + c.n, 0);
  const code = p => keys.map(k => p[k] || 0).join('.');
  function summarize(cells) {
    const n = total(cells);
    if (n===0) return null;
    const counts = empty();
    for (const cell of cells) cell.counts.forEach((row,q)=>row.forEach((c,a)=>counts[q][a]+=c));
    return { n, questions:counts.map(row=>row.map(count=>({ count, percent: Math.round(1000*count/n)/10 }))) };
  }
  function prepare(cells) {
    const all = summarize(cells);
    const groups = new Map();
    if (!all) return () => ({all:null, segment:null});
    if (all.n<2*data.minimum) return () => ({all,segment:null});
    let partitions = [cells];
    for (const mask of [1,2,4,3,5,6,7]) {
      const project = c => keys.map((k,i)=> mask & (1<<i) ? c[k] : 0).join('.');
      const candidates = [...new Set(cells.map(project))].sort();
      for (const key of candidates) {
        const next = [];
        const matched = [];
        let safe = true;
        for (const block of partitions) {
          const yes = [], no = [];
          for (const c of block) (project(c)===key ? yes : no).push(c);
          if ((yes.length && total(yes)<data.minimum) || (no.length && total(no)<data.minimum)) {
            safe = false;
            break;
          }
          if (yes.length) { next.push(yes); matched.push(...yes); }
          if (no.length) next.push(no);
        }
        if (safe && total(matched)>=data.minimum && all.n-total(matched)>=data.minimum) {
          partitions = next;
          groups.set(key, summarize(matched));
        }
      }
    }
    return filters => ({ all, segment:groups.get(code(filters)) || null });
  }
module.exports = {prepare,empty,keys};
