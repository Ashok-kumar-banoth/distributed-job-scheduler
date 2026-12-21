import pg from 'pg';
import {readFile} from 'node:fs/promises';
export type DB = pg.Pool;
export type Tx = pg.PoolClient;
export function pool(url = process.env.DATABASE_URL ?? 'postgres://scheduler:scheduler@127.0.0.1:5432/scheduler') {
 const db=new pg.Pool({connectionString:url,max:24,connectionTimeoutMillis:3000,statement_timeout:5000,idleTimeoutMillis:10000});
 db.on('error',e=>console.error(JSON.stringify({event:'pool.idle_error',message:e.message})));return db;
}
export async function migrate(db:DB) { await db.query(await readFile(new URL('../db/schema.sql',import.meta.url),'utf8')); }
export async function tx<T>(db:DB, f:(c:Tx)=>Promise<T>):Promise<T>{
 const c=await db.connect();
 try{await c.query('BEGIN');const result=await f(c);await c.query('COMMIT');return result;}
 catch(e){await c.query('ROLLBACK').catch(()=>{});throw e;}finally{c.release();}
}
