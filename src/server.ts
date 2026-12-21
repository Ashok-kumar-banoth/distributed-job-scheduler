import {pool} from './db.js';import {app} from './api.js';import {log} from './model.js';
const db=pool();await db.query('SELECT 1');
const server=app(db).listen(Number(process.env.PORT??3000),'127.0.0.1',()=>log('api.started',{url:'http://127.0.0.1:'+ (process.env.PORT??3000)}));
function stop(){server.close(()=>void db.end());server.closeIdleConnections();}
process.once('SIGINT',stop);process.once('SIGTERM',stop);
