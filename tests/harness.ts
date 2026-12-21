import EmbeddedPostgres from 'embedded-postgres';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {pool,migrate} from '../src/db.js';import {hash} from '../src/model.js';
export async function harness(){
 const ext=process.env.TEST_DATABASE_URL;
 const dir=await mkdtemp(join(tmpdir(),'dispatch-'));const port=19000+Math.floor(Math.random()*20000);
 const server=ext?null:new EmbeddedPostgres({databaseDir:join(dir,'db'),port,user:'postgres',password:'localtest',persistent:false,autoRehydrateSymlinks:true,postgresFlags:['-c','unix_socket_directories=','-c','listen_addresses=127.0.0.1'],onLog:()=>{},onError:console.error});
 let db:ReturnType<typeof pool>|undefined;let started=false;
 try{
 if(server){await server.initialise();await server.start();started=true;}
 const url=ext??`postgres://postgres:localtest@127.0.0.1:${port}/postgres`;
 db=pool(url);await migrate(db);await db.query('TRUNCATE attempts,jobs,schedules,workers,accounts CASCADE');
 const owner=randomUUID(),other=randomUUID(),admin=randomUUID(),token='a'.repeat(64),otherToken='b'.repeat(64),adminToken='c'.repeat(64);
 await db.query("INSERT INTO accounts VALUES($1,'alice','operator',$2),($3,'bob','operator',$4),($5,'admin','admin',$6)",[owner,hash(token),other,hash(otherToken),admin,hash(adminToken)]);
 const current=db;
 return {db:current,url,owner,other,admin,token,otherToken,adminToken,async close(){await current.end();if(server)await server.stop();await rm(dir,{recursive:true,force:true});}};
 }catch(e){await db?.end();if(started)await server?.stop().catch(()=>{});await rm(dir,{recursive:true,force:true});throw e;}
}
