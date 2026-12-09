// Abstract boundary model: a single worker, 2 queued slots, discrete time 0..2.
const initial={t:0,d:null,closed:false,q:[],terminal:null,cancelled:0,completed:0,admitted:0,discarded:0};
const ops=["request","oneway","close","deadline0","deadline1","deadline2","tick","poll","dispatch"];
const copy=s=>JSON.parse(JSON.stringify(s));
const key=s=>JSON.stringify(s);
function step(s,o,mut=""){
 const n=copy(s);
 function poll(){
  if(n.terminal&&! (mut==="rewrite"))return;
  if(!n.closed)return;
  if(!n.q.length)n.terminal="drained";
  else if(n.d!==null&&n.t>=n.d){n.terminal="timeout";n.discarded+=n.q.length;n.cancelled+=n.q.filter(x=>x==="request").length;n.q=[];}
 }
 if(o==="tick")n.t=Math.min(2,n.t+1);
 if(o==="close")n.closed=true;
 if(o.startsWith("deadline")){n.closed=true;const d=Number(o.at(-1));n.d=n.d===null||mut==="extend"?d:Math.min(d,n.d);}
 if((o==="request"||o==="oneway")&&!n.closed&&n.q.length<2&&n.admitted<3){n.q.push(o);n.admitted++;}
 if(o==="poll")poll();
 if(o==="dispatch"){if(mut!=="skip-poll")poll();if(n.q.length&&n.terminal!=="timeout"){n.q.shift();n.completed++;}}
 return n;
}
function invalid(s,n,o){
 return n.admitted!==n.q.length+n.completed+n.discarded ||
 (s.closed&&!n.closed)||(s.closed&&n.admitted!==s.admitted)||
 (s.d!==null&&n.d>s.d)||(s.terminal!==null&&n.terminal!==s.terminal)||
 (n.terminal!==null&&n.q.length!==0)||
 (o==="dispatch"&&s.closed&&s.d!==null&&s.t>=s.d&&s.q.length>0&&n.completed!==s.completed)||
 (n.cancelled>n.discarded);
}
function verify(mut=""){
 const todo=[initial],seen=new Set([key(initial)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const o of ops){const s=todo[i],n=step(s,o,mut);transitions++;if(invalid(s,n,o))violations++;const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}}
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["extend","rewrite","skip-poll"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("drain deadline invariant or control failed");
console.log(JSON.stringify({baseline,controls}));
