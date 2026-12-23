'use strict';
const { createHmac, randomBytes } = require('node:crypto');
const VERIFY = 'https://api.line.me/oauth2/v2.1/verify';

function createLineAuth({channel, secret, transport=fetch, now=Date.now}) {
  if (!/^[0-9]{6,15}$/.test(channel) || !/^[a-f0-9]{64}$/.test(secret)) throw Error('LINEチャネルIDまたはサーバーの秘密鍵が未設定です。');
  const sessions=new Map();
  const digest=value=>createHmac('sha256',Buffer.from(secret,'hex')).update(value).digest('hex');
  const clean=()=>{for(const [k,v] of sessions) if(v.until<=now())sessions.delete(k)};
  async function login(idToken) {
    if(typeof idToken!=='string' || idToken.length<10 || idToken.length>8192) return null;
    const res=await transport(VERIFY,{
      method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},
      body:new URLSearchParams({id_token:idToken,client_id:channel}),
      redirect:'error',signal:AbortSignal.timeout(6000)
    });
    if(!res.ok)return null;
    const c=await res.json();
    const seconds=Math.floor(now()/1000);
    if(c.iss!=='https://access.line.me' || c.aud!==channel || typeof c.sub!=='string' ||
       !/^U[0-9a-f]{32}$/i.test(c.sub) || !Number.isSafeInteger(c.exp) || c.exp<=seconds ||
       !Number.isSafeInteger(c.iat) || c.iat>seconds+60 || c.exp<=c.iat) return null;
    clean();
    if(sessions.size>=10000)throw Error('セッション上限');
    const session=randomBytes(32).toString('hex');
    const identity={account:digest('libase-minna-v1/'+channel+'/'+c.sub),until:Math.min(c.exp*1000, now()+15*60*1000)};
    sessions.set(session,identity);
    return {session,identity};
  }
  function lookup(token) {
    const who=sessions.get(token);
    return who && who.until>now()?who:null;
  }
  const proof=(identity,id)=>digest('topic/'+id+'/'+identity.account);
  return {login,lookup,proof,clean};
}
module.exports={createLineAuth};
