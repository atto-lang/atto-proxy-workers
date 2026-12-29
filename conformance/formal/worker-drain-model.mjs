// Bounded abstract drain model: 2 actors, capacity 2 each, request/one-way.
// Checks monotonic admission closure and exact quiescence, not Rust refinement.
const initial={drain:false,live:[true,true],q:[[],[]]};
const key=s=>JSON.stringify(s);
const copy=s=>JSON.parse(key(s));
const ops=[["drain",0],...Array.from({length:2},(_,a)=>["register","request","oneway","dispatch","cancel","stop"].map(o=>[o,a])).flat()];
function step(s,[o,a],mutant=""){
 const n=copy(s), q=n.q[a];
 if(o==="drain") n.drain=true;
 else if(o==="register"){if(!n.live[a]&&(!n.drain||mutant==="reopen")) n.live[a]=true;}
 else if(o==="request"||o==="oneway"){if(n.live[a]&&q.length<2&&(!n.drain||mutant==="admit"))q.push(o);}
 else if(o==="dispatch"&&n.live[a])q.shift();
 else if(o==="cancel"&&n.live[a]){const i=q.indexOf("request");if(i>=0)q.splice(i,1);}
 else if(o==="stop"){n.live[a]=false;n.q[a]=[];}
 return n;
}
function bad(s,n,[o,a],mutant){
 const actual=n.drain&&(mutant==="ignore-oneway"?n.q.every(q=>!q.includes("request")):n.q.every(q=>q.length===0));
 const expected=n.drain&&n.q.flat().length===0;
 return actual!==expected || (s.drain&&!n.drain) || (s.drain&&((o==="register"&&!s.live[a]&&n.live[a])||(["request","oneway"].includes(o)&&n.q[a].length>s.q[a].length))) || n.q.some((q,i)=>q.length>2||(!n.live[i]&&q.length!==0));
}
function verify(mutant=""){
 const seen=new Map([[key(initial),initial]]), todo=[initial];let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const op of ops){const s=todo[i],n=step(s,op,mutant);transitions++;if(bad(s,n,op,mutant))violations++;const k=key(n);if(!seen.has(k)){seen.set(k,n);todo.push(n);}}
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["admit","reopen","ignore-oneway"].map(m=>[m,verify(m)]));
if(baseline.violations!==0||Object.values(controls).some(r=>!r.violations))throw Error("drain invariant or negative control failed");
console.log(JSON.stringify({baseline,controls}));
