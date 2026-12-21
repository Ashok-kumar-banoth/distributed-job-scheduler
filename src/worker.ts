import {randomUUID} from 'node:crypto';
import {setTimeout as sleep} from 'node:timers/promises';
import {pathToFileURL} from 'node:url';
import {pool,type DB} from './db.js';
import {claim,finish,heartbeat,materialize,recover,registerWorker,renew,type Policy} from './queue.js';
import {execute,log} from './model.js';
export interface Options {concurrency:number;leaseMs:number;pollMs:number;policy:Policy;label?:string;quiet?:boolean}
export async function runWorker(db:DB,opt:Options,stop:AbortSignal){
 if(!Number.isInteger(opt.concurrency)||opt.concurrency<1||opt.concurrency>64||!Number.isInteger(opt.leaseMs)||opt.leaseMs<300||!Number.isInteger(opt.pollMs)||opt.pollMs<10||!['fifo','priority'].includes(opt.policy))throw new Error('Invalid worker options');
 const id=randomUUID();await registerWorker(db,id,opt.label??'worker',opt.concurrency);
 const emit=(e:string,d:Record<string,unknown>)=>{if(!opt.quiet)log(e,{worker:id,...d});};
 emit('worker.started',{concurrency:opt.concurrency,policy:opt.policy});
 const maintain=async()=>{while(!stop.aborted){try{await heartbeat(db,id);await recover(db);await materialize(db);}catch(e){emit('maintenance.error',{error:String(e)});}await sleep(opt.pollMs,undefined,{signal:stop}).catch(()=>{});}};
 const slot=async()=>{while(!stop.aborted){
 try{
 const j=await claim(db,id,opt.leaseMs,opt.policy);
 if(!j){await sleep(opt.pollMs,undefined,{signal:stop}).catch(()=>{});continue;}
 emit('job.claimed',{job:j.id,attempt:j.attempt_seq});
 const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),j.timeout_ms);
 const pulseStop=new AbortController();
 const pulse=(async()=>{while(!pulseStop.signal.aborted){await sleep(Math.max(50,Math.floor(opt.leaseMs/3)),undefined,{signal:pulseStop.signal}).catch(()=>{});if(pulseStop.signal.aborted)break;try{if(!await renew(db,j,opt.leaseMs)){controller.abort();break;}}catch{controller.abort();break;}}})();
 try{
 let result:unknown,error:string|undefined;
 try{result=await execute(j.task,j.payload,controller.signal);}catch(e){error=e instanceof Error?e.message:String(e);}
 // An aborted attempt leaves a running row for deadline/lease recovery; cancellation already fenced it.
 if(!controller.signal.aborted){const accepted=await finish(db,j,result,error);emit('job.finished',{job:j.id,accepted,error});}
 }finally{clearTimeout(timer);pulseStop.abort();await pulse;}
 }catch(e){emit('slot.error',{error:String(e)});await sleep(opt.pollMs,undefined,{signal:stop}).catch(()=>{});}
 }};
 try{await Promise.all([maintain(),...Array.from({length:opt.concurrency},slot)]);}
 finally{await db.query('UPDATE workers SET stopped_at=clock_timestamp() WHERE id=$1',[id]);emit('worker.stopped',{});}
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
 const db=pool(),stop=new AbortController();
 process.once('SIGINT',()=>stop.abort());process.once('SIGTERM',()=>stop.abort());
 try{await runWorker(db,{concurrency:Number(process.env.WORKER_CONCURRENCY??4),leaseMs:Number(process.env.LEASE_MS??3000),pollMs:Number(process.env.POLL_MS??100),policy:(process.env.SCHEDULING_POLICY??'priority') as Policy},stop.signal);}finally{await db.end();}
}
