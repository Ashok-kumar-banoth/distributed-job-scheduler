import {randomUUID} from 'node:crypto';
import {type DB,type Tx,tx} from './db.js';
import {backoff,fingerprint,type Input} from './model.js';
export type Policy='fifo'|'priority';
export class Conflict extends Error{}
export class Missing extends Error{}
export interface Job {id:string; owner_id:string; task:string; payload:Input['payload']; priority:number; state:string; available_at:Date; created_at:Date; max_attempts:number; cycle_attempts:number; attempt_seq:number; timeout_ms:number; backoff_ms:number; worker_id:string|null; lease_token:string|null; lease_until:Date|null; deadline_at:Date|null; finished_at:Date|null; last_error:string|null; result:unknown}
export async function submit(db:DB,owner:string,key:string,i:Input){
 return tx(db,async c=>{
 // One key namespace per account across both resource types. Serialize only same-account submissions.
 await c.query('SELECT id FROM accounts WHERE id=$1 FOR UPDATE',[owner]);
 const prior=await c.query('SELECT id,fingerprint, false AS recurring FROM jobs WHERE owner_id=$1 AND idem_key=$2 UNION ALL SELECT id,fingerprint,true FROM schedules WHERE owner_id=$1 AND idem_key=$2',[owner,key]);
 const fp=fingerprint(i);
 if(prior.rowCount){const p=prior.rows[0];if(p.fingerprint!==fp)throw new Conflict('Idempotency key reused with different input');return {id:p.id,recurring:p.recurring,replayed:true};}
 const id=randomUUID();const args=[id,owner,i.task,JSON.stringify(i.payload),i.priority,i.maxAttempts,i.timeoutMs,i.backoffMs,i.runAt??null,key,fp];
 if(i.intervalSeconds)await c.query('INSERT INTO schedules(id,owner_id,task,payload,priority,max_attempts,timeout_ms,backoff_ms,next_at,idem_key,fingerprint,interval_seconds) VALUES($1,$2,$3,$4,$5,$6,$7,$8,COALESCE($9::timestamptz,clock_timestamp()),$10,$11,$12)',[...args,i.intervalSeconds]);
 else await c.query('INSERT INTO jobs(id,owner_id,task,payload,priority,max_attempts,timeout_ms,backoff_ms,available_at,idem_key,fingerprint) VALUES($1,$2,$3,$4,$5,$6,$7,$8,COALESCE($9::timestamptz,clock_timestamp()),$10,$11)',args);
 return {id,recurring:!!i.intervalSeconds,replayed:false};
 });
}
export async function registerWorker(db:DB,id:string,label:string,concurrency:number){
 await db.query('INSERT INTO workers(id,label,concurrency) VALUES($1,$2,$3)',[id,label,concurrency]);
}
export async function heartbeat(db:DB,id:string){await db.query('UPDATE workers SET heartbeat_at=clock_timestamp() WHERE id=$1 AND stopped_at IS NULL',[id]);}
export async function claim(db:DB,worker:string,leaseMs:number,policy:Policy):Promise<Job|undefined>{
 return tx(db,async c=>{
 const order=policy==='priority'?'priority DESC,available_at,created_at,id':'available_at,created_at,id';
 const r=await c.query<Job>(`WITH pick AS (SELECT id FROM jobs WHERE state='queued' AND available_at<=clock_timestamp() ORDER BY ${order} LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE jobs j SET state='running',worker_id=$1,lease_token=$2,lease_until=clock_timestamp()+$3*interval '1 millisecond',deadline_at=clock_timestamp()+timeout_ms*interval '1 millisecond',cycle_attempts=cycle_attempts+1,attempt_seq=attempt_seq+1 FROM pick WHERE j.id=pick.id RETURNING j.*`,[worker,randomUUID(),leaseMs]);
 const j=r.rows[0];if(j)await c.query('INSERT INTO attempts(job_id,seq,worker_id,token) VALUES($1,$2,$3,$4)',[j.id,j.attempt_seq,worker,j.lease_token]);return j;
 });
}
export async function renew(db:DB,j:Job,leaseMs:number){
 return tx(db,async c=>{await c.query('SELECT id FROM jobs WHERE id=$1 FOR UPDATE',[j.id]);
 const r=await c.query("UPDATE jobs SET lease_until=clock_timestamp()+$3*interval '1 millisecond' WHERE id=$1 AND lease_token=$2 AND state='running' AND lease_until>clock_timestamp() AND deadline_at>clock_timestamp()",[j.id,j.lease_token,leaseMs]);return r.rowCount===1;});
}
const clear="worker_id=NULL,lease_token=NULL,lease_until=NULL,deadline_at=NULL";
async function endAttempt(c:Tx,j:Job,outcome:string,error:string|null){
 await c.query('UPDATE attempts SET outcome=$3,error=$4,ended_at=clock_timestamp() WHERE job_id=$1 AND seq=$2 AND outcome=\'running\'',[j.id,j.attempt_seq,outcome,error]);
}
async function failure(c:Tx,j:Job,outcome:string,error:string){
 const retry=j.cycle_attempts<j.max_attempts;
 await c.query(`UPDATE jobs SET state=$2,available_at=CASE WHEN $2='queued' THEN clock_timestamp()+$3*interval '1 millisecond' ELSE available_at END,finished_at=CASE WHEN $2='failed' THEN clock_timestamp() ELSE NULL END,last_error=$4,${clear} WHERE id=$1`,[j.id,retry?'queued':'failed',backoff(j.backoff_ms,j.cycle_attempts),error]);
 await endAttempt(c,j,outcome,error);
}
export async function finish(db:DB,j:Job,result:unknown,error?:string){
 return tx(db,async c=>{
 await c.query('SELECT id FROM jobs WHERE id=$1 FOR UPDATE',[j.id]);
 const r=await c.query<Job>("SELECT * FROM jobs WHERE id=$1 AND lease_token=$2 AND state='running' AND lease_until>clock_timestamp() AND deadline_at>clock_timestamp() FOR UPDATE",[j.id,j.lease_token]);
 const current=r.rows[0];if(!current)return false;
 if(error!==undefined)await failure(c,current,'error',error.slice(0,500));
 else {await c.query(`UPDATE jobs SET state='succeeded',result=$2,finished_at=clock_timestamp(),last_error=NULL,${clear} WHERE id=$1`,[j.id,JSON.stringify(result)]);await endAttempt(c,current,'succeeded',null);}
 return true;
 });
}
export async function recover(db:DB){
 return tx(db,async c=>{
 const r=await c.query<Job & {expired_deadline:boolean}>("SELECT *,deadline_at<=clock_timestamp() AS expired_deadline FROM jobs WHERE state='running' AND (lease_until<=clock_timestamp() OR deadline_at<=clock_timestamp()) ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED");
 for(const j of r.rows)await failure(c,j,j.expired_deadline?'timeout':'lost',j.expired_deadline?'Execution deadline exceeded':'Worker lease expired');
 return r.rowCount??0;
 });
}
export async function materialize(db:DB){
 return tx(db,async c=>{
 const r=await c.query("SELECT * FROM schedules WHERE active AND next_at<=clock_timestamp() ORDER BY next_at LIMIT 50 FOR UPDATE SKIP LOCKED");
 for(const s of r.rows){
 await c.query('INSERT INTO jobs(id,owner_id,schedule_id,scheduled_tick,task,payload,priority,max_attempts,timeout_ms,backoff_ms,available_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$4) ON CONFLICT(schedule_id,scheduled_tick) DO NOTHING',[randomUUID(),s.owner_id,s.id,s.next_at,s.task,JSON.stringify(s.payload),s.priority,s.max_attempts,s.timeout_ms,s.backoff_ms]);
 // Coalesce missed ticks; maintain original fixed-rate phase with database clock.
 await c.query("UPDATE schedules SET next_at=next_at+(floor(extract(epoch FROM (clock_timestamp()-next_at))/interval_seconds)+1)*interval_seconds*interval '1 second' WHERE id=$1",[s.id]);
 }
 return r.rowCount??0;
 });
}
export async function change(db:DB,id:string,owner:string,admin:boolean,action:'cancel'|'retry'){
 return tx(db,async c=>{
 const r=await c.query<Job>('SELECT * FROM jobs WHERE id=$1 AND (owner_id=$2 OR $3) FOR UPDATE',[id,owner,admin]);const j=r.rows[0];if(!j)throw new Missing('Job not found');
 if(action==='cancel'){
 if(!['queued','running'].includes(j.state))throw new Conflict('Only active jobs can be cancelled');
 if(j.state==='running')await endAttempt(c,j,'cancelled','Cancelled by operator');
 await c.query(`UPDATE jobs SET state='cancelled',finished_at=clock_timestamp(),last_error='Cancelled by operator',${clear} WHERE id=$1`,[id]);
 }else{
 if(j.state!=='failed')throw new Conflict('Only failed jobs can be retried');
 await c.query("UPDATE jobs SET state='queued',cycle_attempts=0,available_at=clock_timestamp(),finished_at=NULL,last_error=NULL WHERE id=$1",[id]);
 }
 });
}
