// Finite independent progress model: 2 workers, one global outstanding
// credit, max 2 queued tasks per worker, bounded admissions.
const initial={slots:[{phase:"idle",q:0},{phase:"idle",q:0}],accepted:0,done:0};
const copy=s=>JSON.parse(JSON.stringify(s)),key=s=>JSON.stringify(s);
const ops=["admit","start","complete","collect","quarantine"];
const outstanding=s=>s.slots.filter(x=>["running","result"].includes(x.phase)).length;
function verify(mut=""){
 const todo=[initial],seen=new Set([key(initial)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(let w=0;w<2;w++)for(const op of ops){
  const s=todo[i],n=copy(s),x=n.slots[w],old=s.slots[w];
  const credit=mut==="refund-complete"?n.slots.filter(v=>v.phase==="running").length:outstanding(n);
  if(op==="admit"&&x.phase==="idle"&&x.q<2&&n.accepted<5){x.q++;n.accepted++;}
  if(op==="start"&&x.q&&(credit<1||mut==="restart-result"&&x.phase==="result")&&(x.phase==="idle"||mut==="restart-result"&&x.phase==="result")){x.phase="running";x.q--;}
  if(op==="complete"&&x.phase==="running")x.phase="result";
  if(op==="collect"&&x.phase==="result"){x.phase="idle";n.done++;}
  if(op==="quarantine"&&x.phase==="result"){x.phase="quarantine";n.done++; }
  if(mut==="barrier"&&op==="collect"&&s.slots[1-w].q>0&&old.phase==="result"){x.phase="result";n.done=s.done;}
  transitions++;
  if(outstanding(n)>1||n.slots.some(v=>v.q<0||v.q>2)||n.accepted!==n.done+outstanding(n)+n.slots.reduce((sum,v)=>sum+v.q,0))violations++;
  if(old.phase==="result"&&op==="start"&&x.phase!=="result")violations++;
  if(old.phase==="result"&&op==="collect"&&x.phase!=="idle")violations++;
  if(old.phase==="quarantine"&&x.phase!=="quarantine")violations++;
  if(key(n.slots[1-w])!==key(s.slots[1-w]))violations++;
  const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["refund-complete","restart-result","barrier"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("executor invariant or negative control failed");
console.log(JSON.stringify({baseline,controls}));
