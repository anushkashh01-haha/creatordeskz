const fs=require('fs'),path=require('path'),crypto=require('crypto'),{z}=require('zod'),{AsyncLocalStorage}=require('async_hooks');
const {McpServer}=require('@modelcontextprotocol/sdk/server/mcp.js');
const {StreamableHTTPServerTransport}=require('@modelcontextprotocol/sdk/server/streamableHttp.js');
const E=process.env,PASS=E.APP_PASSWORD,URL_=E.SUPABASE_URL,KEY=E.SUPABASE_SECRET_KEY;
const TOKEN=crypto.createHmac('sha256',KEY||'').update('mcp:'+PASS).digest('hex').slice(0,40),store=new AsyncLocalStorage();
async function rest(q,method='GET',body){const r=await fetch(URL_.replace(/\/$/,'')+'/rest/v1/r'+q,{method,headers:{apikey:KEY,'content-type':'application/json',prefer:'return=representation'},body:body&&JSON.stringify(body)});if(!r.ok)throw Error('Database: '+await r.text());return r.json()}
async function loadRows(){const all=[];for(;;){const p=await rest('?select=*&order=id&limit=1000&offset='+all.length);all.push(...p);if(p.length<1000)return all}}
async function insert(type,data){const[row]=await rest('','POST',{type,data});store.getStore().push(row);return row.id}
async function update(id,data,filter=''){const[row]=await rest('?id=eq.'+Number(id)+filter,'PATCH',{data});if(row)store.getStore().find(x=>x.id===row.id).data=data;return row}
const STAGES=['New enquiry','Contacted','Negotiation','Deal confirmed','In progress','Content submitted','Approved','Published','Payment pending','Completed','Rejected / Cancelled'];
// ! required, # number, @ date
const S={
brand:'name!,industry,contact,email,phone,social,website,history,communication,status,notes',
campaign:'name!,brand_id!#,stage,fee!#,advance#,platform,content_type,brief,objectives,audience,start@,end@,submission_deadline@,publishing_deadline@,approval_deadline@',
deliverable:'campaign_id!#,name!,format,quantity#,shoot_date@,due@!,feedback,revision,approval,publish_date@,done',
email:'brand_id#,campaign_id#,to,subject!,body!,category,status,send_at,error',
shoot:'name!,campaign_id#,date@!,start,end,location,type,photographer,editor,team,equipment,props,links,notes,status',
meeting:'title!,brand_id#,contact,date@!,time,duration#,link,agenda,notes,actions,follow_up@,status',
invoice:'campaign_id!#,number!,issued@,due@,amount!#,tax_percent#,payment_details,status',
payment:'campaign_id!#,invoice_id#,amount!#,date@!',
expense:'campaign_id#,category!,amount!#,date@!,notes',
task:'title!,description,category,campaign_id#,priority,assignee,due@,status',
content:'title!,campaign_id#,platform,format,caption,planned@,published@,link,approval,status'};
const F=t=>S[t].split(',').map(s=>({k:s.replace(/[!#@]/g,''),req:s.includes('!'),num:s.includes('#'),date:s.includes('@')}));
const today=()=>new Date().toLocaleDateString('en-CA',{timeZone:E.TZ_NAME||'Asia/Kolkata'});
const list=t=>store.getStore().filter(x=>x.type===t).map(x=>({id:x.id,...x.data}));
const get=(t,id)=>{const x=list(t).find(x=>x.id===Number(id));if(!x)throw Error(`${t} ${id} not found`);return x};
function clean(t,d){const o={};for(const f of F(t)){let v=d[f.k];if(v===undefined)continue;
 if(v===''||v===null){if(f.req)throw Error(f.k+' is required');o[f.k]='';continue}
 if(f.num){v=Number(v);if(!Number.isFinite(v)||v<0)throw Error(f.k+' must be a positive number')}
 else v=String(v);
 if(f.date&&(!/^\d{4}-\d\d-\d\d$/.test(v)||isNaN(Date.parse(v))))throw Error(f.k+' must be YYYY-MM-DD');
 if(f.k.endsWith('_id'))get(f.k.slice(0,-3),v);
 if(f.k==='stage'&&!STAGES.includes(v))throw Error('stage must be one of '+STAGES.join(', '));
 o[f.k]=v}return o}
async function save(t,d,id){const old=id?get(t,id):{};let n=clean(t,d);
 if(t==='email'){if(['sent','sending'].includes(old.status))throw Error('Email already sent or sending');
  delete n.error;if(n.status&&!['draft','scheduled'].includes(n.status))throw Error('status must be draft or scheduled');
  if((n.status||old.status)==='scheduled'){const m={...old,...n};if(!m.to||isNaN(Date.parse(m.send_at)))throw Error('Scheduling needs a recipient and send_at (ISO date-time with offset)')}
  if(!id)n.status||='draft'}
 const o={...old,...n};delete o.id;
 for(const f of F(t))if(f.req&&(o[f.k]===undefined||o[f.k]===''))throw Error(f.k+' is required');
 if(t==='campaign')o.stage||='New enquiry';
 if(id)await update(id,o);
 else id=await insert(t,o);
 if(!old.id&&t!=='log'||t==='payment')await log(`${id&&old.id?'Updated':'Added'} ${t}: ${o.name||o.title||o.subject||o.number||o.amount}`);
 return{id:Number(id),...o}}
const log=m=>insert('log',{text:m,at:new Date().toISOString()});
async function send(id){const m=get('email',id);if(['sent','sending'].includes(m.status))throw Error('Already '+m.status);
 if(!m.to)throw Error('Add a recipient first');
 if(!E.RESEND_API_KEY||!E.MAIL_FROM)return{id:m.id,sent:false,demo_mode:true,message:'Demo mode: email NOT sent. Set RESEND_API_KEY and MAIL_FROM.'};
 const put=async(p,f)=>{const{id:_,...o}=Object.assign({...m},p);const row=await update(m.id,o,f);if(row)Object.assign(m,p);return row};
 if(!await put({status:'sending'},'&data->>status=eq.'+m.status))throw Error('Email is already being sent');
 try{const r=await fetch('https://api.resend.com/emails',{method:'POST',headers:{authorization:'Bearer '+E.RESEND_API_KEY,'content-type':'application/json'},body:JSON.stringify({from:E.MAIL_FROM,to:[m.to],subject:m.subject,text:m.body}),signal:AbortSignal.timeout(15000)});
  if(!r.ok)throw Error(await r.text());await put({status:'sent',sent_at:new Date().toISOString(),error:''});await log('Email sent: '+m.subject)}
 catch(e){await put({status:'failed',error:e.message})}
 return{...m,sent:m.status==='sent'}}
function summary(){const C=list('campaign').filter(c=>c.stage!==STAGES[10]),P=list('payment'),X=list('expense'),I=list('invoice'),t=today(),sum=a=>a.reduce((s,x)=>s+x.amount,0);
 const rows=C.filter(c=>STAGES.indexOf(c.stage)>=3).map(c=>{const got=sum(P.filter(p=>p.campaign_id===c.id))+0,inv=I.filter(i=>i.campaign_id===c.id),due=inv.map(i=>i.due).filter(Boolean).sort()[0]||'',left=Math.max(c.fee-got,0);
  return{campaign_id:c.id,campaign:c.name,brand:get('brand',c.brand_id).name,platform:c.platform||'Other',fee:c.fee,advance:c.advance||0,received:got,remaining:left,due,status:!left?'Fully paid':due&&due<t?'Overdue':got?'Partially paid':inv.length?'Invoice sent':'Not invoiced'}});
 const by=k=>rows.reduce((o,r)=>(o[r[k]]=(o[r[k]]||0)+r.received,o),{}),done=C.filter(c=>c.stage==='Completed').length;
 return{total_earnings:sum(P),earnings_this_month:sum(P.filter(p=>p.date.startsWith(t.slice(0,7)))),pending:rows.reduce((s,r)=>s+r.remaining,0),overdue:rows.filter(r=>r.status==='Overdue').reduce((s,r)=>s+r.remaining,0),expenses:sum(X),net_profit:sum(P)-sum(X),completed:done,average_fee:rows.length?Math.round(rows.reduce((s,r)=>s+r.fee,0)/rows.length):0,by_brand:by('brand'),by_platform:by('platform'),by_month:P.reduce((o,p)=>(o[p.date.slice(0,7)]=(o[p.date.slice(0,7)]||0)+p.amount,o),{}),payments:rows}}
function mcp(){const s=new McpServer({name:'creatordesk',version:'1.0.0'});
 const tool=(name,description,shape,fn)=>s.registerTool(name,{description,inputSchema:shape},async a=>{try{return{content:[{type:'text',text:JSON.stringify(await fn(a))}]}}catch(e){return{isError:true,content:[{type:'text',text:e.message}]}}});
 const shape=(t,partial)=>Object.fromEntries(F(t).map(f=>{let v=f.num?z.number():z.string();if(f.k==='stage')v=z.enum(STAGES);if(f.date)v=v.describe('YYYY-MM-DD');return[f.k,partial||!f.req?v.optional():v]}));
 const id={id:z.number()};
 const add=(n,t,d='')=>tool(n,`Create ${t}. ${d}`,shape(t),a=>save(t,a));
 const upd=(n,t)=>tool(n,`Update ${t}`,{...id,...shape(t,true)},({id,...a})=>save(t,a,id));
 const ls=(n,t)=>tool(n,`List ${t} records`,{},()=>list(t));
 add('create_brand','brand','Check list_brands first to avoid duplicates.');upd('update_brand','brand');ls('list_brands','brand');
 tool('get_brand_details','Brand with campaigns and emails',id,a=>({...get('brand',a.id),campaigns:list('campaign').filter(c=>c.brand_id===a.id),emails:list('email').filter(e=>e.brand_id===a.id)}));
 add('create_campaign','campaign','One collaboration = one campaign.');upd('update_campaign','campaign');ls('list_campaigns','campaign');
 tool('get_campaign','Campaign with deliverables',id,a=>({...get('campaign',a.id),deliverables:list('deliverable').filter(d=>d.campaign_id===a.id)}));
 tool('update_campaign_status','Move pipeline stage',{...id,stage:z.enum(STAGES)},a=>save('campaign',{stage:a.stage},a.id));
 add('add_deliverable','deliverable','One record per dated item.');upd('update_deliverable','deliverable');
 add('create_personalised_email_draft','email','You write the subject and body. Saved as draft.');upd('update_email','email');
 tool('schedule_email','Schedule; send_at is ISO with offset',{...id,send_at:z.string()},a=>save('email',{status:'scheduled',send_at:a.send_at},a.id));
 tool('send_email','Send now. Only when the user asks.',id,a=>send(a.id));
 tool('list_scheduled_emails','Scheduled queue',{},()=>list('email').filter(e=>e.status==='scheduled'));
 tool('cancel_scheduled_email','Return to draft',id,a=>save('email',{status:'draft'},a.id));
 for(const[c,u,l,t]of[['create_shoot','update_shoot','list_shoots','shoot'],['schedule_meeting','update_meeting','list_meetings','meeting'],['create_task','update_task','list_tasks','task']]){add(c,t);upd(u,t);ls(l,t)}
 tool('mark_task_complete','Complete a task',id,a=>save('task',{status:'Completed'},a.id));
 add('create_invoice','invoice');add('record_payment','payment');add('add_expense','expense');
 tool('get_financial_summary','Totals from records',{},summary);
 tool('list_pending_payments','Unpaid campaigns',{},()=>summary().payments.filter(p=>p.remaining>0));
 add('create_content_entry','content');ls('list_content_calendar','content');
 tool('update_content_status','Set content status',{...id,status:z.string()},a=>save('content',{status:a.status},a.id));
 return s}
module.exports=async(q,res)=>{const out=(c,d,type='application/json',h={})=>{res.writeHead(c,{'content-type':type,...h});res.end(type==='application/json'?JSON.stringify(d):d)};
 try{if(!PASS||!URL_||!KEY)return out(500,{error:'Set APP_PASSWORD, SUPABASE_URL and SUPABASE_SECRET_KEY'});
  const u=new URL(q.url,'http://x'),p=u.searchParams.get('__p')||u.pathname;
  if(p.startsWith('/.well-known/'))return out(404,{});
  let body=q.body;if(body===undefined){body='';for await(const c of q){body+=c;if(body.length>1e6)return out(413,{})}}
  if(typeof body==='string'||Buffer.isBuffer(body))body=body.length?JSON.parse(body):{};
  const isMcp=p==='/mcp/'+TOKEN,isCron=p==='/cron/'+TOKEN;
  if(!isMcp&&!isCron&&q.headers.authorization!=='Basic '+Buffer.from('creator:'+PASS).toString('base64'))return out(401,'Login required','text/plain',{'www-authenticate':'Basic realm="CreatorDesk"'});
  if(p==='/')return out(200,fs.readFileSync(path.join(__dirname,'..','app.html')),'text/html; charset=utf-8');
  await store.run(await loadRows(),async()=>{
   if(isMcp){if(q.method!=='POST')return out(405,{});const t=new StreamableHTTPServerTransport({sessionIdGenerator:undefined,enableJsonResponse:true});await mcp().connect(t);return t.handleRequest(q,res,body)}
   if(isCron){let n=0;if(E.RESEND_API_KEY&&E.MAIL_FROM)for(const m of list('email'))if(m.status==='scheduled'&&Date.parse(m.send_at)<=Date.now()&&n<5){await send(m.id);n++}return out(200,{processed:n})}
   if(p==='/api/all')return out(200,{mcp_path:'/mcp/'+TOKEN,schema:Object.fromEntries(Object.keys(S).map(t=>[t,F(t)])),stages:STAGES,today:today(),email_live:!!(E.RESEND_API_KEY&&E.MAIL_FROM),summary:summary(),log:list('log').slice(-10).reverse(),data:Object.fromEntries(Object.keys(S).map(t=>[t,list(t)]))});
   if(q.method==='POST'&&q.headers['content-type']==='application/json'){
    if(p==='/api/save'&&S[body.type])return out(200,await save(body.type,body.data,body.id));
    if(p==='/api/send')return out(200,await send(body.id))}
   out(404,{error:'Not found'})})
 }catch(e){if(!res.headersSent)out(400,{error:e.message})}
};

