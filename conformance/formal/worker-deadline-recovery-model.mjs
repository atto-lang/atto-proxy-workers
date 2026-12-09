// Bounded deadline observation and timeout recovery classification.
// One active request, two queued IDs, monotonic logical clock.
const initial={time:0,deadline:3,draining:false,active:1,queued:[2,3],completed:[],abandoned:[],uncertain:[],terminal:false,cancelled:false};
const key=s=>JSON.stringify(s),copy=s=>JSON.parse(key(s));
function verify(mut=""){
 const todo=[initial],seen=new Set([key(initial)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const op of ["tick","drain0","drain1","drain2","observe","finish","poll"]){
  const s=todo[i],n=copy(s);
  if(op==="tick"&&n.time<3)n.time++;
  if(op.startsWith("drain")&&!n.terminal){const d=Number(op.at(-1));n.draining=true;n.deadline=mut==="extend"?d:Math.min(n.deadline,d);}
  const expired=n.draining&&n.time>=n.deadline;
  if(op==="observe"&&expired&&n.active&&mut!=="ignore-active")n.cancelled=true;
  if(op==="finish"&&n.active){
   if(expired){if(mut!=="omit-active")n.uncertain.push(n.active);n.abandoned.push(...n.queued);n.queued=[];n.terminal=true;}
   else n.completed.push(n.active);
   n.active=0;
  }
  if(op==="poll"&&expired&&!n.active&&!n.terminal){n.abandoned.push(...n.queued);n.queued=[];n.terminal=true;}
  transitions++;
  const ids=[...(n.active?[n.active]:[]),...n.queued,...n.completed,...n.abandoned,...n.uncertain];
  if(ids.length!==3||new Set(ids).size!==3||n.deadline>s.deadline||
    op==="observe"&&expired&&n.active&&!n.cancelled||n.terminal&&(n.active||n.queued.length))violations++;
  const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["extend","ignore-active","omit-active"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("deadline model failed");
console.log(JSON.stringify({baseline,controls}));
