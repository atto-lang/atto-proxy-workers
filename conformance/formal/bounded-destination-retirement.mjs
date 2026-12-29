// Bounded abstract arithmetic/refinement test, not Rust execution.
const MAX=(1n<<63n)-1n, STEP=256n;
const floors=[0n,1n,255n,256n,257n,MAX-257n,MAX-256n,MAX-1n,MAX];
const clamp=(a,b)=>a<b?a:b;
function actual(f,t,auth,partial,pending,mut){
 if((!auth&&mut!=='auth')||t<=0n||t<f)return null;
 const limit=mut==='overflow'?BigInt.asIntN(64,f+STEP):clamp(MAX,f+STEP);
 if(!partial&&t>limit)return null;
 const n=mut==='unbounded'?t:clamp(t,limit);
 if(pending!==null&&pending<=n&&mut!=='pending')return null;
 return n;
}
function oracle(f,t,auth,partial,pending){
 if(!auth||t<=0n||t<f)return null;
 const distance=t-f;
 if(distance>STEP&&!partial)return null;
 const n=f+clamp(distance,STEP);
 if(pending!==null&&pending<=n)return null;
 return n;
}
let checks=0;const mutations={auth:0,overflow:0,unbounded:0,pending:0};
for(const f of floors)for(const t of floors)for(const auth of [false,true])for(const partial of [false,true]){
 for(const p of [null,...floors.filter(n=>n>f)]){
  const want=oracle(f,t,auth,partial,p),got=actual(f,t,auth,partial,p);
  if(got!==want)throw Error('refinement mismatch');
  if(got!==null&&(got<f||got>t||got-f>STEP))throw Error('bound');
  for(const m of Object.keys(mutations))mutations[m]+=Number(actual(f,t,auth,partial,p,m)!==want);
  checks++;
 }
}
if(Object.values(mutations).some(n=>!n))throw Error('undetected mutation');
console.log('BOUNDED_DESTINATION_RETIREMENT_PASS',checks,JSON.stringify(mutations));
