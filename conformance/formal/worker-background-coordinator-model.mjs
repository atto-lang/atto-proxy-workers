// Finite coordinator model: one worker, one output slot, one pending event.
// Distinct admitted messages are conserved across queue/running/result/stop.
const initial={accepted:0,q:0,running:0,result:0,pending:0,output:0,consumed:0,stop:false};
const ops=["admit","dispatch","finish","collect","publish","consume","stop"];
const copy=s=>({...s}),key=s=>JSON.stringify(s);
function verify(mut=""){
 const seen=new Set([key(initial)]),todo=[initial];let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const op of ops){
  const s=todo[i],n=copy(s);
  if(op==="admit"&&n.accepted<4&&n.q<2){n.accepted++;n.q++;}
  if(op==="dispatch"&&!n.stop&&n.q&&!n.running&&!n.result&&(!n.pending||mut==="pump-full")){n.q--;n.running++;}
  if(op==="finish"&&n.running){n.running--;n.result++;}
  if(op==="collect"&&!n.stop&&n.result&&!n.pending){n.result--;n.pending++;}
  if(op==="publish"&&!n.stop&&n.pending&&(!n.output||mut==="unbounded-output")){n.pending--;n.output++;}
  if(op==="consume"&&n.output){n.output--;n.consumed++;}
  if(op==="stop"){n.stop=true;if(mut==="discard-stop")n.pending=0;}
  transitions++;
  if(n.accepted!==n.q+n.running+n.result+n.pending+n.output+n.consumed||n.running+n.result>1||n.pending>1||n.output>1||n.q>2)violations++;
  if(s.pending&&op==="dispatch"&&n.running>s.running)violations++;
  if(s.stop&&op==="dispatch"&&n.running>s.running)violations++;
  const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["pump-full","unbounded-output","discard-stop"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("coordinator model or control failed");
console.log(JSON.stringify({baseline,controls}));
