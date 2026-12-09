// Independent SQLite range refinement: canonical positive i64 IDs, not Rust execution.
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync} from 'node:fs';
const scan='SELECT id,length(CAST(id AS BLOB))+length(payload)+16,committed FROM accepted_v2 WHERE id>? AND id<=? ORDER BY id LIMIT 257';
if(process.argv[2]!=='--offline-model') assert.ok(readFileSync(new URL('./destination.rs',import.meta.url),'utf8').includes(scan),'production SQL drift');
const max=9223372036854775807n;
const key=n=>'seq:'+n.toString().padStart(19,'0');
const d=new DatabaseSync(':memory:');
d.exec('CREATE TABLE accepted_v2(id TEXT NOT NULL, epoch INTEGER NOT NULL, fence INTEGER NOT NULL, payload BLOB NOT NULL, committed INTEGER NOT NULL, PRIMARY KEY(id,epoch));');
const rows=new Map();
for(const center of [1n,1000n,1000000n,1000000000n,1000000000000n,1000000000000000n,1000000000000000000n,max]){
  for(let j=-520n;j<=520n;j++){const n=center+j;if(n>0n&&n<=max&&n%7n!==0n)rows.set(n,{n,charge:39+Number(n%17n),committed:Number(n%5n!==0n)});}
}
const sorted=[...rows.values()].sort((a,b)=>a.n<b.n?-1:a.n>b.n?1:0);
const insert=d.prepare('INSERT INTO accepted_v2 VALUES(?,1,1,?,?)');
d.exec('BEGIN');for(const r of sorted)insert.run(key(r.n),Buffer.alloc(r.charge-39),r.committed);d.exec('COMMIT');
const query=d.prepare(scan);let windows=0,returned=0;
for(const center of [1n,1000n,1000000n,1000000000n,1000000000000n,1000000000000000n,1000000000000000000n,max]){
 for(let shift=-300n;shift<=300n;shift+=3n){let floor=center+shift;if(floor<0n)floor=0n;if(floor>max)floor=max;
  for(const width of [0n,1n,2n,17n,255n,256n]){const end=floor+width>max?max:floor+width;
   const expected=sorted.filter(r=>r.n>floor&&r.n<=end).map(r=>[key(r.n),r.charge,r.committed]);
   const actual=query.all(key(floor),key(end)).map(r=>Object.values(r));
   assert.deepEqual(actual,expected);assert.ok(actual.length<=256);windows++;returned+=actual.length;
  }
 }
}
assert.equal(d.prepare('PRAGMA integrity_check').get().integrity_check,'ok');d.close();
console.log('RETIREMENT_SEQUENCE_ORDER_PASS',JSON.stringify({keys:rows.size,windows,returned,scope:'independent SQLite query refinement'}));
