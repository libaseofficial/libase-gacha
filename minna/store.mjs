import {readFileSync} from 'node:fs';
import {randomBytes,createHmac} from 'node:crypto';
import data from './data.cjs';
import stats from './stats.cjs';

const ddl=readFileSync(new URL('./schema.sql',import.meta.url),'utf8');

export function surveyStore(pool){
  let ready;
  const cache=new Map();
  const get=async(sql,args=[]) => (await pool.query(sql,args)).rows;
  async function setup(){
    await pool.query(ddl);
    await get('INSERT INTO libase_minna.config(version,account_key) VALUES(1,$1) ON CONFLICT DO NOTHING',[randomBytes(32).toString('hex')]);
    const [row]=await get('SELECT account_key FROM libase_minna.config WHERE version=1');
    if(!row || !/^[a-f0-9]{64}$/.test(row.account_key)) throw Error('Configuration unavailable');
    return row.account_key;
  }
  const init=()=>ready??=setup().catch(e=>{ready=null;throw e});
  async function enter(account){
    const key=await init();
    const code=createHmac('sha256',Buffer.from(key,'hex')).update('admin-status/v1/'+account).digest('hex').slice(0,20).toUpperCase();
    await get('INSERT INTO libase_minna.participants(account,code) VALUES($1,$2) ON CONFLICT (account) DO NOTHING',[account,code]);
    const [row]=await get(`SELECT gender,age,job,ARRAY(SELECT topic FROM libase_minna.completions c
      WHERE c.account=p.account ORDER BY topic) AS answered FROM libase_minna.participants p WHERE account=$1`,[account]);
    return {profile:row.gender===null?null:{gender:row.gender,age:row.age,job:row.job},answered:row.answered};
  }
  const profile=(account,fields)=>get('UPDATE libase_minna.participants SET gender=$2,age=$3,job=$4 WHERE account=$1',
    [account,fields?.gender??null,fields?.age??null,fields?.job??null]);
  // One statement ties the receipt and all three counters together. No raw answers table.
  async function vote(account,id,answers){
    const [out]=await get(`WITH person AS (
      SELECT account,gender,age,job FROM libase_minna.participants WHERE account=$1 AND gender IS NOT NULL FOR SHARE
    ), accepted AS (
      INSERT INTO libase_minna.completions(account,topic) SELECT account,$2 FROM person
      ON CONFLICT DO NOTHING RETURNING account
    ), written AS (
      INSERT INTO libase_minna.totals AS counts(topic,gender,age,job,question,choice,votes)
        SELECT $2,gender,age,job,v.q,v.a,1 FROM accepted JOIN person USING(account)
        CROSS JOIN (VALUES(0,$3::smallint),(1,$4::smallint),(2,$5::smallint)) AS v(q,a)
        ORDER BY v.q
        ON CONFLICT(topic,gender,age,job,question,choice) DO UPDATE SET votes=counts.votes+1 RETURNING 1
    ) SELECT EXISTS(SELECT 1 FROM person) AS registered,(SELECT count(*)::int FROM written) AS count`,[account,id,...answers]);
    if(!out.registered)return null;
    if(out.count===3)cache.delete(id);
    return out.count===3;
  }
  const authorized=async(account,id)=>(await get('SELECT 1 FROM libase_minna.completions WHERE account=$1 AND topic=$2',[account,id])).length>0;
  async function results(id,filters){
    const now=Date.now();
    let hit=cache.get(id);
    if(!hit||hit.until<=now){
      const cells=new Map();
      const rows=await get('SELECT gender,age,job,question,choice,votes FROM libase_minna.totals WHERE topic=$1',[id]);
      for(const {gender,age,job,question,choice,votes} of rows){
        const key=[gender,age,job].join('.');
        if(!cells.has(key))cells.set(key,{gender,age,job,n:0,counts:stats.empty()});
        const cell=cells.get(key);cell.counts[question][choice]=votes;
        if(!question)cell.n+=votes;
      }
      hit={until:now+1500,summarize:stats.prepare([...cells.values()])};
      cache.set(id,hit);
    }
    return hit.summarize(filters);
  }
  async function report(after){
    const people=await get(`SELECT code,(gender IS NOT NULL) AS registered, ARRAY(
      SELECT topic FROM libase_minna.completions c WHERE c.account=p.account
    ) AS answered FROM libase_minna.participants p WHERE code > $1 ORDER BY code LIMIT 251`,[after]);
    return people.map(p=>({code:p.code,registered:p.registered,completed:data.topics.map(t=>p.answered.includes(t.id))}));
  }
  return {init,enter,profile,vote,authorized,results,report};
}
