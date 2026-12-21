import {pool,migrate} from './db.js';
import {randomUUID} from 'node:crypto';
import {hash} from './model.js';
const db=pool();
try{
 await migrate(db);
 for(const [name,role,token] of [['admin','admin',process.env.ADMIN_TOKEN],['operator','operator',process.env.OPERATOR_TOKEN]]){
 if(token){if(token.length<32)throw new Error('Tokens must contain at least 32 characters; generate random values');await db.query('INSERT INTO accounts(id,name,role,token_hash) VALUES($1,$2,$3,$4) ON CONFLICT(name) DO UPDATE SET token_hash=EXCLUDED.token_hash',[randomUUID(),name,role,hash(token)]);}
 }
 console.log('Schema initialized; supplied account tokens provisioned.');
}finally{await db.end();}
