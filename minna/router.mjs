import express from 'express';
import basicAuth from 'express-basic-auth';
import {isIP} from 'node:net';
import {surveyStore} from './store.mjs';
import {createLineAuth} from './line-auth.cjs';
import data from './data.cjs';
import {keys} from './stats.cjs';
import {render} from './view.cjs';

const shop='https://libase.shop';
const channel='2012853204';
const exact=(o,fields)=>!!o&&typeof o==='object'&&!Array.isArray(o)&&Object.keys(o).length===fields.length&&fields.every(f=>Object.hasOwn(o,f));
const valid=(key,v)=>keys.includes(key)&&Number.isInteger(v)&&v>0&&v<data.fields[key].length;
const error=(res,status)=>res.status(status).json({error:status});

export function registerMinna(app,{pool,env=process.env,transport=fetch}){
  const router=express.Router();
  const store=surveyStore(pool);
  const rates=new Map(),streams=new Map();
  let auth;
  const ensure=async()=>{
    const secret=await store.init();
    return auth??=createLineAuth({channel,secret,transport});
  };
  function allow(key,max){
    const now=Date.now();
    let hit=rates.get(key);
    if(!hit||hit.until<=now){
      if(rates.size>=20000)return false;
      hit={n:0,until:now+60000};rates.set(key,hit);
    }
    return ++hit.n<=max;
  }
  const timer=setInterval(()=>{
    auth?.clean();
    for(const [key,r] of rates)if(r.until<=Date.now())rates.delete(key);
    for(const [res] of streams)res.write(': keep-alive\n\n');
  },15000);
  timer.unref();
  router.use((req,res,next)=>{
    res.set({'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer',
      'X-Frame-Options':'DENY','Content-Security-Policy':"default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"});
    if(env.LIBASE_MINNA_DISABLED==='true')return error(res,404);
    const ip=req.get('x-forwarded-for')?.split(',').at(-1)?.trim();
    req.minnaIP=ip&&isIP(ip)?ip:req.socket.remoteAddress;
    next();
  });
  router.get('/health',async(req,res)=>{await ensure();res.json({ready:true,version:data.version})});
  const admin=env.LIBASE_SURVEY_ADMIN_PASSWORD;
  if(typeof admin==='string'&&admin.length>=16){
    router.get('/admin',(req,res,next)=>{
      if(req.get('origin')&&req.get('origin')!=='https://libase-gacha.onrender.com')return error(res,403);
      if(!allow('admin:'+req.minnaIP,20))return error(res,429);
      next();
    },basicAuth({users:{admin},challenge:true,realm:'LIBASE Minna'}),async(req,res)=>{
      const after=req.query.after??'';
      if(typeof after!=='string'||(after&&!/^[A-F0-9]{20}$/.test(after)))return error(res,400);
      await ensure();
      const rows=await store.report(after);
      const nav='<p>このページ内で絞り込みます。1ページ250人まで。　'+
        (after?'<a href="/minna/admin">先頭に戻る</a>　':'')+
        (rows.length>250?'<a href="?after='+rows[249].code+'">次のページへ</a>':'')+'</p>';
      res.set('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
      res.type('html').send(render(rows.slice(0,250)).replace('</section>','</section>'+nav));
    });
  }
  const api=express.Router();
  api.use((req,res,next)=>{
    res.vary('Origin');
    if(req.get('origin')!==shop)return error(res,403);
    res.set({'Access-Control-Allow-Origin':shop,'Access-Control-Allow-Headers':'Content-Type, Authorization',
      'Access-Control-Allow-Methods':'GET, POST, OPTIONS','Access-Control-Max-Age':'600'});
    if(req.method==='OPTIONS')return res.status(204).end();
    if(req.method==='POST'&&!req.is('application/json'))return error(res,415);
    if(req.method==='POST'&&req.originalUrl.includes('?'))return error(res,400);
    if(!allow('ip:'+req.minnaIP,1800))return error(res,429);
    next();
  });
  api.use(express.json({limit:'10kb',strict:true,inflate:false}));
  api.post('/session',async(req,res)=>{
    if(!allow('session:'+req.minnaIP,80))return error(res,429);
    if(!exact(req.body,['idToken']))return error(res,400);
    const line=await ensure();
    const ticket=await line.login(req.body.idToken);
    if(!ticket)return error(res,401);
    const {session,identity}=ticket;
    const state=await store.enter(identity.account);
    res.json({session,until:identity.until,...state});
  });
  api.use((req,res,next)=>{
    const token=/^Bearer ([a-f0-9]{64})$/.exec(req.get('authorization')||'')?.[1];
    const user=auth?.lookup(token);
    if(!user)return error(res,401);
    if(!allow('user:'+user.account,300))return error(res,429);
    req.minna=user;
    next();
  });
  api.post('/profile',async(req,res)=>{
    const p=req.body?.profile;
    if(!exact(req.body,['profile']) || (p!==null&&(!exact(p,keys)||!keys.every(k=>valid(k,p[k])))))return error(res,422);
    if(!allow('profile:'+req.minna.account,20))return error(res,429);
    await store.profile(req.minna.account,p);
    res.json({saved:true});
  });
  api.post('/:topic/vote',async(req,res)=>{
    const topic=data.topics.find(t=>t.id===req.params.topic);
    if(!topic)return error(res,404);
    if(!allow('vote:'+req.minna.account,30))return error(res,429);
    const a=req.body?.answers;
    if(!exact(req.body,['version','answers'])||req.body.version!==data.version||!Array.isArray(a)||a.length!==topic.questions.length||
       !a.every((v,i)=>Number.isInteger(v)&&v>=0&&v<topic.questions[i].length-1))return error(res,422);
    const fresh=await store.vote(req.minna.account,topic.id,a);
    if(fresh===null)return error(res,409);
    res.status(fresh?201:200).json({accepted:true,duplicate:!fresh});
    if(fresh)for(const [client,id] of streams)if(topic.id===id)client.write('data: refresh\n\n');
  });
  async function check(req,res,next){
    const {topic}=req.params;
    if(!data.topics.some(t=>t.id===topic))return error(res,404);
    if(!await store.authorized(req.minna.account,topic))return error(res,403);
    next();
  }
  api.get('/:topic/results',check,async(req,res)=>{
    const filters={};
    for(const [key,value] of new URLSearchParams(req.originalUrl.split('?').slice(1).join('?'))){
      if(!valid(key,Number(value))||String(Number(value))!==value||Object.hasOwn(filters,key))return error(res,400);
      filters[key]=Number(value);
    }
    res.json(await store.results(req.params.topic,filters));
  });
  api.get('/:topic/events',check,(req,res)=>{
    if(req.originalUrl.includes('?'))return error(res,400);
    if(streams.size>=500)return error(res,503);
    res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-store, no-transform','X-Accel-Buffering':'no'});
    streams.set(res,req.params.topic);
    const timeout=setTimeout(()=>res.end(),Math.max(0,req.minna.until-Date.now()));
    res.on('close',()=>{clearTimeout(timeout);streams.delete(res)});
    res.write('retry: 3500\ndata: refresh\n\n');
  });
  router.use('/api/v1',api);
  router.use((_req,res)=>error(res,404));
  router.use((err,req,res,_next)=>{
    if(res.headersSent)return res.destroy();
    error(res,[400,413,415].includes(err.status)?err.status:503);
  });
  app.use('/minna',router);
  return ()=>{clearInterval(timer);for(const [client] of streams)client.end()};
}
