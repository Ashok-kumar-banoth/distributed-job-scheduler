import express from 'express';
import helmet from 'helmet';
import {randomUUID} from 'node:crypto';
import {z} from 'zod';
import {type DB} from './db.js';
import {input,hash,log} from './model.js';
import {submit,change,Conflict,Missing} from './queue.js';
type Account={id:string;name:string;role:'admin'|'operator'};
const uuid=z.uuid();
export function app(db:DB){
 const api=express();api.disable('x-powered-by');api.use(helmet());api.use(express.json({limit:'16kb'}));
 api.use((req,res,next)=>{const id=randomUUID(),start=performance.now();res.setHeader('X-Request-Id',id);res.on('finish',()=>log('http',{id,method:req.method,path:req.path,status:res.statusCode,ms:Math.round(performance.now()-start)}));next();});
 api.get('/api/health',async(_req,res)=>{await db.query('SELECT 1');res.json({ok:true});});
 // Per-process bounded failed-auth throttling; intentionally not distributed.
 const failures=new Map<string,{count:number;until:number}>();
 api.use('/api',async(req,res,next)=>{
 const ip=req.ip??'unknown',now=Date.now();if(failures.size>=10000)for(const [k,v] of failures)if(v.until<=now)failures.delete(k);
 const entry=failures.get(ip);if(entry&&entry.until>now&&entry.count>=30){res.status(429).json({error:'Too many invalid credentials'});return;}
 const token=req.get('authorization')?.match(/^Bearer ([A-Za-z0-9_-]{32,256})$/)?.[1];
 const a=token?(await db.query<Account>('SELECT id,name,role FROM accounts WHERE token_hash=$1',[hash(token)])).rows[0]:undefined;
 if(!a){if(entry&&entry.until>now)entry.count++;else if(failures.size<10000||entry)failures.set(ip,{count:1,until:now+60000});res.status(401).json({error:'Invalid bearer token'});return;}
 res.locals.account=a;next();
 });
 const account=(res:express.Response)=>res.locals.account as Account;
 api.get('/api/me',(_req,res)=>res.json(account(res)));
 api.post('/api/jobs',async(req,res)=>{
 const key=z.string().min(1).max(128).regex(/^[A-Za-z0-9_.:-]+$/).parse(req.get('Idempotency-Key'));
 const i=input.parse(req.body);const r=await submit(db,account(res).id,key,i);res.status(r.replayed?200:201).json(r);
 });
 const state=z.enum(['queued','running','succeeded','failed','cancelled']).optional();
 api.get('/api/jobs',async(req,res)=>{
 const a=account(res);const s=state.parse(req.query.state);const limit=z.coerce.number().int().min(1).max(200).default(50).parse(req.query.limit);
 const r=await db.query("SELECT id,owner_id,schedule_id,task,payload,priority,state,created_at,available_at,finished_at,cycle_attempts,max_attempts,attempt_seq,last_error,result FROM jobs WHERE (owner_id=$1 OR $2) AND ($3::text IS NULL OR state=$3) ORDER BY created_at DESC,id LIMIT $4",[a.id,a.role==='admin',s??null,limit]);res.json(r.rows);
 });
 api.get('/api/jobs/:id',async(req,res)=>{
 const a=account(res),id=uuid.parse(req.params.id);
 const r=await db.query("SELECT id,owner_id,schedule_id,task,payload,priority,state,created_at,available_at,finished_at,cycle_attempts,max_attempts,attempt_seq,last_error,result FROM jobs WHERE id=$1 AND (owner_id=$2 OR $3)",[id,a.id,a.role==='admin']);
 if(!r.rowCount)throw new Missing('Job not found');
 const h=await db.query('SELECT seq,worker_id,started_at,ended_at,outcome,error FROM attempts WHERE job_id=$1 ORDER BY seq',[id]);res.json({...r.rows[0],attempts:h.rows});
 });
 for(const action of ['cancel','retry'] as const)api.post('/api/jobs/:id/'+action,async(req,res)=>{const a=account(res);await change(db,uuid.parse(req.params.id),a.id,a.role==='admin',action);res.json({ok:true});});
 api.get('/api/schedules',async(_req,res)=>{const a=account(res);res.json((await db.query('SELECT id,task,priority,interval_seconds,next_at,active FROM schedules WHERE owner_id=$1 OR $2 ORDER BY next_at LIMIT 200',[a.id,a.role==='admin'])).rows);});
 api.post('/api/schedules/:id/stop',async(req,res)=>{const a=account(res);const r=await db.query('UPDATE schedules SET active=false WHERE id=$1 AND (owner_id=$2 OR $3)',[uuid.parse(req.params.id),a.id,a.role==='admin']);if(!r.rowCount)throw new Missing('Schedule not found');res.json({ok:true});});
 api.get('/api/metrics',async(_req,res)=>{
 const a=account(res),args=[a.id,a.role==='admin'];
 const counts=await db.query('SELECT state,count(*)::int AS count FROM jobs WHERE owner_id=$1 OR $2 GROUP BY state',args);
 const attempts=await db.query("SELECT outcome,count(*)::int AS count FROM attempts a JOIN jobs j ON j.id=a.job_id WHERE j.owner_id=$1 OR $2 GROUP BY outcome",args);
 const workerCount=a.role==='admin'?(await db.query("SELECT count(*)::int AS count FROM workers WHERE stopped_at IS NULL AND heartbeat_at>clock_timestamp()-interval '10 seconds'")).rows[0].count:null;
 res.json({jobs:counts.rows,attempts:attempts.rows,activeWorkers:workerCount});
 });
 api.get('/api/workers',async(_req,res)=>{if(account(res).role!=='admin'){res.status(403).json({error:'Admin required'});return;}res.json((await db.query("SELECT id,label,concurrency,heartbeat_at,stopped_at FROM workers ORDER BY heartbeat_at DESC LIMIT 100")).rows);});
 api.use('/api',(_req,res)=>res.status(404).json({error:'Not found'}));
 api.use(express.static('dist'));
 api.use((e:unknown,_req:express.Request,res:express.Response,_next:express.NextFunction)=>{
 if(e instanceof z.ZodError){res.status(400).json({error:'Invalid input',issues:e.issues.map(i=>({path:i.path,message:i.message}))});return;}
 if(e instanceof Conflict||e instanceof Missing){res.status(e instanceof Conflict?409:404).json({error:e.message});return;}
 if(e instanceof SyntaxError){res.status(400).json({error:'Invalid JSON'});return;}
 if(typeof e==='object'&&e!==null&&'status' in e&&e.status===413){res.status(413).json({error:'Body too large'});return;}
 log('http.error',{error:String(e)});res.status(500).json({error:'Internal server error'});
 });
 return api;
}
