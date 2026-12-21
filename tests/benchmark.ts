import {harness} from './harness.js';import {runWorker} from '../src/worker.js';import {input} from '../src/model.js';import {submit,claim,recover,registerWorker,finish} from '../src/queue.js';import {randomUUID} from 'node:crypto';import {sleep} from './support.js';import {writeFile,mkdir} from 'node:fs/promises';import {cpus,platform} from 'node:os';
import {spawn} from 'node:child_process';import {once} from 'node:events';import assert from 'node:assert/strict';
const h=await harness();
const n=120,repeats=3;const samples:unknown[]=[];
function dist(a:number[]){const s=[...a].sort((x,y)=>x-y);return {median:s[Math.ceil(s.length*.5)-1],p95:s[Math.ceil(s.length*.95)-1],max:s.at(-1)};}
async function waitFor<T>(f:()=>Promise<T|undefined>,ms=20000):Promise<T>{const end=Date.now()+ms;while(Date.now()<end){const x=await f();if(x!==undefined)return x;await sleep(10);}throw Error('Benchmark timed out');}
try{
 const version=(await h.db.query('SELECT version()')).rows[0].version;
 for(let repeat=0;repeat<repeats;repeat++)for(const policy of (repeat%2?['priority','fifo']:['fifo','priority']) as ('priority'|'fifo')[]){
 await h.db.query('TRUNCATE attempts,jobs,schedules,workers CASCADE');
 // Identical workload: 90 low-priority then 30 high-priority jobs, 8ms each, all queued before start.
 for(let i=0;i<n;i++)await submit(h.db,h.owner,randomUUID(),input.parse({task:'delay',payload:{ms:8},priority:i<90?0:9}));
 const start=performance.now();const startedAt=new Date();
 const stop=new AbortController(),opt={concurrency:4,leaseMs:1000,pollMs:20,policy,quiet:true};
 const runs=[runWorker(h.db,opt,stop.signal),runWorker(h.db,opt,stop.signal)];
 let elapsed=0;
 try{await waitFor(async()=> (await h.db.query("SELECT count(*)::int n FROM jobs WHERE state='succeeded'")).rows[0].n===n?true:undefined);elapsed=performance.now()-start;}finally{stop.abort();await Promise.all(runs);}
 const r=await h.db.query("SELECT j.priority,extract(epoch FROM (a.started_at-j.available_at))*1000 AS scheduling_ms,extract(epoch FROM (a.ended_at-a.started_at))*1000 AS execution_ms,extract(epoch FROM (a.started_at-$1::timestamptz))*1000 AS dispatch_ms FROM jobs j JOIN attempts a ON a.job_id=j.id WHERE a.outcome='succeeded'",[startedAt]);
 assert.equal(r.rowCount,n);assert.equal((await h.db.query('SELECT count(*)::int n FROM attempts')).rows[0].n,n);
 const val=(rows:typeof r.rows,key:string)=>dist(rows.map(x=>Number(x[key])));
 samples.push({repeat,policy,jobs:n,workers:2,slots:8,elapsedMs:elapsed,throughput:n/(elapsed/1000),schedulingMs:val(r.rows,'scheduling_ms'),executionMs:val(r.rows,'execution_ms'),highDispatchMs:val(r.rows.filter(x=>x.priority===9),'dispatch_ms'),lowDispatchMs:val(r.rows.filter(x=>x.priority===0),'dispatch_ms')});
 }
 await h.db.query('TRUNCATE attempts,jobs,schedules,workers CASCADE');
 // Real child process crash after persisted claim, not a simulated exception.
 const j=await submit(h.db,h.owner,randomUUID(),input.parse({task:'delay',payload:{ms:1200},backoffMs:10,timeoutMs:5000}));
 const child=spawn(process.execPath,['--import','tsx','src/worker.ts'],{env:{...process.env,DATABASE_URL:h.url,WORKER_CONCURRENCY:'1',LEASE_MS:'500',POLL_MS:'20'},stdio:['ignore','ignore','inherit']});
 const exit=once(child,'exit');
 let crash;
 try{
 const old=await waitFor(async()=>{const r=(await h.db.query("SELECT * FROM jobs WHERE id=$1 AND state='running'",[j.id])).rows[0];return r??undefined;});
 child.kill('SIGKILL');await exit;const killed=performance.now();
 const stop=new AbortController();const survivor=runWorker(h.db,{concurrency:1,leaseMs:500,pollMs:20,policy:'fifo',quiet:true},stop.signal);
 try{
 const fresh=await waitFor(async()=>{const r=(await h.db.query("SELECT * FROM jobs WHERE id=$1 AND attempt_seq=2",[j.id])).rows[0];return r??undefined;});
 const reclaimMs=performance.now()-killed;
 await waitFor(async()=> (await h.db.query("SELECT state FROM jobs WHERE id=$1",[j.id])).rows[0].state==='succeeded'?true:undefined);
 const history=(await h.db.query('SELECT outcome,started_at,ended_at FROM attempts WHERE job_id=$1 ORDER BY seq',[j.id])).rows;
 assert.deepEqual(history.map(x=>x.outcome),['lost','succeeded']);assert.notEqual(fresh.lease_token,old.lease_token);
 crash={leaseMs:500,reclaimMs,completedMs:performance.now()-killed,attemptOutcomes:history.map(x=>x.outcome)};
 }finally{stop.abort();await survivor;}
 }finally{if(child.exitCode===null&&child.signalCode===null){child.kill('SIGKILL');await exit;}}
 // Real plans: mixed eligible/future jobs, compare planner choice with sequential scans forced.
 await h.db.query('TRUNCATE attempts,jobs,schedules,workers CASCADE');
 await h.db.query("INSERT INTO jobs(id,owner_id,task,payload,priority,available_at,max_attempts,timeout_ms,backoff_ms) SELECT gen_random_uuid(),$1,'echo','{}',g%10,clock_timestamp()+CASE WHEN g%20=0 THEN interval '-1 second' ELSE interval '1 hour' END,3,1000,10 FROM generate_series(1,10000) g",[h.owner]);
 await h.db.query('ANALYZE jobs');
 const c=await h.db.connect();let plans;
 try{
 const q="EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT id FROM jobs WHERE state='queued' AND available_at<=clock_timestamp() ORDER BY priority DESC,available_at,created_at,id LIMIT 1";
 const indexed=(await c.query(q)).rows[0]['QUERY PLAN'][0];
 await c.query('SET enable_indexscan=off;SET enable_indexonlyscan=off;SET enable_bitmapscan=off');
 const sequential=(await c.query(q)).rows[0]['QUERY PLAN'][0];
 plans={fixture:10000,eligible:500,query:q,indexed,sequential};
 }finally{c.release();}
 const report={environment:{node:process.version,postgres:version,platform:platform(),cpu:cpus()[0]?.model},method:'Prequeued synthetic 8 ms delay tasks, two worker identities in one process with four slots each, alternating order across three repeats. Scheduling latency includes preload; dispatch latency starts at worker launch. Execution latency includes DB completion. Throughput includes workers startup and polling; excludes preload and HTTP. Crash uses actual terminated child process. No production SLA.',samples,crash,plans};
 await mkdir('results',{recursive:true});await writeFile('results/benchmark.json',JSON.stringify(report,null,2)+'\n');console.log(JSON.stringify({samples,crash,plans:{index:plans.indexed['Execution Time'],seq:plans.sequential['Execution Time']}},null,2));
}finally{await h.close();}
