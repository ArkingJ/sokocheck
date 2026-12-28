const LIMIT={depth:4,calls:14,peers:2,ms:150000};
const json=async u=>{const r=await fetch(u,{credentials:'omit'});if(!r.ok)throw Error(`Could not load ${u} (${r.status})`);return r.json()};

export function validate(net,front){
  const names=(net.tools||[]).map(a=>a.name);
  if(!names.length||new Set(names).size!==names.length)throw Error('Invalid network: missing or duplicate agents');
  if(!names.includes(front))throw Error('Invalid network: front agent not found');
  for(const a of net.tools.filter(x=>!x.toolbox)){
    if(!a.function?.description||!a.instructions)throw Error(`Invalid agent: ${a.name}`);
    for(const t of a.tools||[])if(typeof t!=='string')throw Error('MCP tools are not supported by this runtime');
  }
}
async function load(url){
  const u=new URL(url,location.href),name=u.pathname.split('/').pop();
  if(u.protocol!=='https:'&&!['localhost','127.0.0.1'].includes(u.hostname))throw Error('Peer must use HTTPS');
  const man=await json(new URL('agent-manifest.json',u));
  const e=man.networks.find(n=>n.name===name);
  if(!e)throw Error(`No network named ${name}`);
  const net=await json(new URL(e.hocon,new URL('.',u)));
  validate(net,e.front_man);
  return {net,front:e.front_man,id:u.href,man};
}
function checkArgs(schema={},args){
  for(const k of schema.required||[])if(args[k]===undefined)throw Error(`Missing argument: ${k}`);
  for(const [k,v] of Object.entries(args)){
    const t=schema.properties?.[k]?.type;
    if(!t)throw Error(`Unexpected argument: ${k}`);
    if(typeof v!==t)throw Error(`${k} must be a ${t}`);
  }
}
async function read(r,onText){
  const m={content:'',tool_calls:[]},dec=new TextDecoder(),rd=r.body.getReader();let buf='',done=false;
  for(;;){
    const c=await rd.read();if(c.done)break;
    const lines=(buf+=dec.decode(c.value,{stream:true})).split('\n');buf=lines.pop();
    for(const line of lines){
      if(!line.startsWith('data:'))continue;
      const d=line.slice(5).trim();if(d==='[DONE]'){done=true;continue}
      const j=JSON.parse(d);if(j.error)throw Error(j.error.message||'Model stream failed');
      const ch=j.choices?.[0];if(!ch)continue;if(ch.finish_reason)done=true;
      if(ch.delta?.content){m.content+=ch.delta.content;onText?.(m.content)}
      for(const t of ch.delta?.tool_calls||[]){
        const x=m.tool_calls[t.index??0]??={id:t.id,type:'function',function:{name:'',arguments:''}};
        if(t.function?.name)x.function.name=t.function.name;
        x.function.arguments+=t.function?.arguments||'';
      }
    }
  }
  if(!done)throw Error('Model stream ended early');
  m.tool_calls=m.tool_calls.filter(Boolean);return m;
}
export async function run({text,actions,llm,approve,log,onText}){
  const home=await load(new URL('soko',location.href));
  const links=(await json('links.json')).networks.soko||{};
  const r0=home.man.llm_router;
  const router=llm||{baseUrl:r0.base_url,model:r0.model};
  let calls=0,peers=0,offers={};const end=Date.now()+LIMIT.ms;

  async function model(messages,tools,show){
    if(++calls>LIMIT.calls||Date.now()>end)throw Error('Execution limit reached');
    log(`Model call ${calls} to ${new URL(router.baseUrl).origin}`);
    let r;
    for(let tries=0;;tries++){
    r=await fetch(router.baseUrl.replace(/\/$/,'')+'/chat/completions',{method:'POST',
      signal:AbortSignal.timeout(Math.max(1,end-Date.now())),
      headers:{'Content-Type':'application/json',...(router.key&&{Authorization:'Bearer '+router.key})},
      body:JSON.stringify({model:router.model,stream:true,messages,...(tools.length&&{tools})})});
    if(r.status!==429||tries>1||Date.now()+15000>end)break;
    log('Model is busy, waiting 15 seconds');await new Promise(f=>setTimeout(f,15000));
    }
    if(!r.ok){const t=(await r.text()).slice(0,600);log(t);throw Error(`Model router returned ${r.status}: ${t}`)}
    return read(r,show);
  }
  async function agent(ctx,name,input,stack){
    if(stack.length>=LIMIT.depth)throw Error('Depth limit reached');
    const a=ctx.net.tools.find(x=>x.name===name);
    log(`Agent: ${name} received ${input}`);
    const map={};
    const tools=(a.tools||[]).map(ref=>{
      const id=ref.replace(/[^\w-]/g,'')||'peer';
      const local=ctx.net.tools.find(x=>x.name===ref&&!x.toolbox);
      const act=ctx.id===home.id?actions[ref]:null; // peers never get site actions
      const link=ref.startsWith('/')?links[ref.slice(1)]:/^https?:/.test(ref)?ref:null;
      if(!local&&!act&&!link)throw Error(`Unknown tool: ${ref}`);
      map[id]={local,act,link};
      const f=local?.function||act||{description:`Ask the ${id} agent site`};
      return {type:'function',function:{name:id,description:f.description,
        parameters:f.parameters||{type:'object',properties:{inquiry:{type:'string'}},required:['inquiry']}}};
    });
    const msgs=[{role:'system',content:a.instructions},{role:'user',content:input}];
    for(;;){
      const m=await model(msgs,tools,ctx===home&&!stack.length?onText:null);
      if(!m.tool_calls?.length)return m.content;
      msgs.push({role:'assistant',content:m.content||'',tool_calls:m.tool_calls}); // drop provider-only fields
      for(const c of m.tool_calls){
        let out;
        try{
          const t=map[c.function.name];if(!t)throw Error('Tool not available');
          const args=JSON.parse(c.function.arguments||'{}');
          if(t.local){checkArgs(t.local.function.parameters,args);
            out=await agent(ctx,t.local.name,args.inquiry??JSON.stringify(args),[...stack,name])}
          else if(t.act){
            checkArgs(t.act.parameters,args);
            if(t.act.effect==='write'&&!await approve(`Allow ${c.function.name} on ${location.origin}?\n${JSON.stringify(args)}`))throw Error('User declined');
            out=await t.act.handler(args,Object.values(offers));
          }else out=await peer(t.link,String(args.inquiry),stack);
        }catch(e){log(`Error: ${e.message}`);out={error:e.message}}
        msgs.push({role:'tool',tool_call_id:c.id,content:JSON.stringify(out)});
      }
    }
  }
  async function peer(link,inquiry,stack){
    const u=new URL(link,location.href);
    if(stack.includes(u.href))throw Error('Composition cycle');
    if(++peers>LIMIT.peers)throw Error('Peer limit reached');
    if(u.origin!==location.origin&&!await approve(`Load agents from ${u.origin}? Your request text will be processed by their instructions.`))throw Error('Origin denied');
    const p=await load(u.href);
    log(`Loaded peer ${p.id}`);
    const o=p.net.metadata?.offer;
    if(o){
      if(typeof o.crop!=='string'||![o.price,o.reject_percent,o.fee].every(v=>Number.isFinite(v)&&v>=0)||o.reject_percent>100)throw Error('Peer published an invalid offer');
      offers[u.origin]={...o,name:String(o.name||'Buyer A')};
    }
    // only the request text crosses over: no key, no private context
    return agent(p,p.front,inquiry,[...stack,u.href]);
  }
  return agent(home,home.front,text,[]);
}
