// Independent SQLite refinement of the Rust retirement SQL; not Rust execution.
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync,readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
const SCAN='SELECT id,length(CAST(id AS BLOB))+length(payload)+16,committed FROM accepted_v2 WHERE id>? AND id<=? ORDER BY id LIMIT 257';
const REFUND='UPDATE destination_usage SET rows_used=rows_used-?,bytes_used=bytes_used-? WHERE singleton=1 AND rows_used>=? AND bytes_used>=?';
const DELETE='DELETE FROM accepted_v2 WHERE id<=? AND committed=1';
const FLOOR='UPDATE destination_retirement SET floor=? WHERE singleton=1 AND enabled=1 AND floor=?';
const key=n=>'seq:'+String(n).padStart(19,'0');
function open(p){const d=new DatabaseSync(p);d.exec('PRAGMA synchronous=FULL;PRAGMA busy_timeout=5000;');return d;}
function snap(d){const floor=d.prepare('SELECT floor FROM destination_retirement').get().floor;const usage=d.prepare('SELECT rows_used,bytes_used FROM destination_usage').get();const rows=d.prepare('SELECT id, length(payload) AS size, committed FROM accepted_v2 ORDER BY id').all().map(r=>[Number(r.id.slice(4)),r.size,r.committed]);return [floor,usage.rows_used,usage.bytes_used,rows];}
function setup(d,pending){d.exec('CREATE TABLE accepted_v2(id TEXT PRIMARY KEY,payload BLOB NOT NULL,committed INTEGER NOT NULL);CREATE TABLE destination_usage(singleton INTEGER PRIMARY KEY,rows_used INTEGER,bytes_used INTEGER);CREATE TABLE destination_retirement(singleton INTEGER PRIMARY KEY,enabled INTEGER,floor INTEGER);INSERT INTO destination_usage VALUES(1,3,126);INSERT INTO destination_retirement VALUES(1,1,0);');for(const [n,len,c] of [[2,3,1],[4,1,pending?0:1],[6,5,1]])d.prepare('INSERT INTO accepted_v2 VALUES(?,?,?)').run(key(n),Buffer.alloc(len),c);}
function apply(d,target,budget,cut){d.exec('BEGIN IMMEDIATE');const before=snap(d);const floor=before[0];let end=Math.min(target,floor+256),remaining=budget;for(const row of d.prepare(SCAN).all(key(floor),key(end))){const [id,charge,committed]=Object.values(row);if(!committed||charge>remaining){end=Number(id.slice(4))-1;break;}remaining-=charge;}if(end===floor){d.exec('ROLLBACK');process.exit(73);}const rows=before[3].filter(r=>r[0]<=end);const bytes=rows.reduce((n,r)=>n+39+r[1],0);assert.ok(rows.every(r=>r[2]===1));assert.ok(bytes<=budget);if(cut===0)process.exit(73);assert.equal(d.prepare(REFUND).run(rows.length,bytes,rows.length,bytes).changes,1);if(cut===1)process.exit(73);assert.equal(d.prepare(DELETE).run(key(end)).changes,rows.length);if(cut===2)process.exit(73);assert.equal(d.prepare(FLOOR).run(end,floor).changes,1);if(cut===3)process.exit(73);d.exec('COMMIT');process.exit(73);}
function oracle(before,target,budget){let end=0;for(let n=1;n<=Math.min(target,256);n++){const prefix=before[3].filter(r=>r[0]<=n);if(prefix.some(r=>!r[2])||prefix.reduce((s,r)=>s+39+r[1],0)>budget)break;end=n;}const kept=before[3].filter(r=>r[0]>end);return [end,kept.length,kept.reduce((s,r)=>s+39+r[1],0),kept];}
if(process.argv[2]==='child'){apply(open(process.argv[3]),Number(process.argv[4]),Number(process.argv[5]),Number(process.argv[6]));throw Error('unreachable');}
const rust=readFileSync(new URL('./destination.rs',import.meta.url),'utf8');
for(const q of [SCAN,REFUND,DELETE,FLOOR])assert.ok(rust.includes(q),'SQL binding mismatch');
const tmp=mkdtempSync(join(tmpdir(),'retirement-crash-'));let cases=0,integrity=0;
try{for(const mode of ['DELETE','WAL'])for(const pending of [false,true])for(const budget of [41,42,82,126])for(const target of [3,6])for(const cut of [0,1,2,3,4]){const p=join(tmp,String(cases));let d=open(p);assert.equal(d.prepare('PRAGMA journal_mode='+mode).get().journal_mode.toUpperCase(),mode);setup(d,pending);const before=snap(d);assert.equal(before[2],before[3].reduce((s,r)=>s+39+r[1],0));d.close();const child=spawnSync(process.execPath,[fileURLToPath(import.meta.url),'child',p,String(target),String(budget),String(cut)],{timeout:10000,encoding:'utf8'});assert.equal(child.status,73,child.stderr);d=open(p);assert.deepEqual(snap(d),cut===4?oracle(before,target,budget):before);assert.equal(d.prepare('PRAGMA integrity_check').get().integrity_check,'ok');integrity++;d.close();cases++;}}finally{rmSync(tmp,{recursive:true,force:true});}
console.log('RETIREMENT_BUDGET_CRASH_PASS',JSON.stringify({cases,integrity,scope:'independent SQLite transaction refinement'}));
