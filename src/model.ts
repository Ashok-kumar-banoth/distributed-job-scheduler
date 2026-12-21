import {z} from 'zod';
import {createHash} from 'node:crypto';
import {setTimeout as sleep} from 'node:timers/promises';
export const input = z.object({
 task:z.enum(['echo','digest','delay','fail']),
 payload:z.object({text:z.string().max(4096).default(''),ms:z.number().int().min(0).max(30000).default(0)}).strict().default({text:'',ms:0}),
 priority:z.number().int().min(0).max(9).default(0),
 runAt:z.iso.datetime({offset:true}).optional(),
 maxAttempts:z.number().int().min(1).max(10).default(3),
 timeoutMs:z.number().int().min(100).max(60000).default(10000),
 backoffMs:z.number().int().min(10).max(60000).default(1000),
 intervalSeconds:z.number().int().min(1).max(86400).optional()
}).strict();
export type Input=z.infer<typeof input>;
export const hash=(s:string)=>createHash('sha256').update(s).digest('hex');
export function fingerprint(i:Input){return hash(JSON.stringify([i.task,i.payload.text,i.payload.ms,i.priority,i.runAt??null,i.maxAttempts,i.timeoutMs,i.backoffMs,i.intervalSeconds??null]));}
export function backoff(base:number,attempt:number){return Math.min(60000,base*2**Math.max(0,attempt-1));}
export async function execute(task:string,payload:Input['payload'],signal:AbortSignal){
 signal.throwIfAborted();
 switch(task){
 case 'echo': return {text:payload.text};
 case 'digest':return {sha256:hash(payload.text)};
 case 'delay':await sleep(payload.ms,undefined,{signal});return {sleptMs:payload.ms};
 case 'fail':throw new Error('Requested demonstration failure');
 default:throw new Error('Unknown task');
 }
}
export function log(event:string,data:Record<string,unknown>={}){console.log(JSON.stringify({time:new Date().toISOString(),event,...data}));}
