// Bounded control request and resource reservation model.
// One command slot, one execution slot, two workers, one pending output.
const initial={live:0,draining:0,busy:0,queued:0,active:0,output:0,stopped:false};
const ops=["submit","take","apply","begin","run","finish","retire","backpressure","consume","stop"];
const key=s=>JSON.stringify(s);
function verify(mut=""){
 const todo=[initial],seen=new Set([key(initial)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const op of ops){
  const s=todo[i],n={...s};
  if(op==="submit"&&!n.stopped&&(n.queued===0||mut==="unbounded-control")&&n.queued<2)n.queued++;
  if(op==="take"&&!n.stopped&&n.queued&&!n.active){n.queued--;n.active++;}
  if(op==="apply"&&n.active&&!n.stopped&&(mut!=="block-control"||!n.output)){if(n.live<2)n.live++;n.active--;}
  if(op==="begin"&&n.live>n.draining)n.draining++;
  if(op==="run"&&n.live>n.busy+n.draining)n.busy++;
  if(op==="finish"&&n.busy)n.busy--;
  if(op==="retire"&&n.draining&&(n.busy===0||mut==="retire-busy")){n.live--;n.draining--;}
  if(op==="backpressure")n.output=1;
  if(op==="consume")n.output=0;
  if(op==="stop")n.stopped=true;
  transitions++;
  if(n.queued>1||n.active>1||n.live>2||n.draining>n.live||n.busy>n.live)violations++;
  if(op==="retire"&&s.busy&&n.live<s.live)violations++;
  if(op==="apply"&&s.active&&!s.stopped&&n.active===s.active)violations++;
  const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["unbounded-control","block-control","retire-busy"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("control model failed");
console.log(JSON.stringify({baseline,controls}));
