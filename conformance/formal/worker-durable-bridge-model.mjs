// Abstract crash/recovery and local result correlation. A valid durable
// lease can only be settled by explicit external confirmation before expiry.
const initial={tick:0,epoch:0,deadline:0,ready:0,done:false,local:0,confirmed:0};
const ops=["claim","local","confirm","tick","recover","crash","complete"];
const key=s=>JSON.stringify(s);
function verify(mut=""){
 const todo=[initial],seen=new Set([key(initial)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++)for(const op of ops){
  const s=todo[i],n={...s};
  const live=!!n.epoch&&!n.done&&n.deadline>n.tick;
  if(op==="claim"&&!n.done&&n.epoch<2&&n.tick>=n.ready&&(n.deadline===0||mut==="early-reclaim"&&n.deadline<=n.tick)){
   n.epoch++;n.deadline=n.tick+2;
  }
  if(op==="local"&&live)n.local=n.epoch;
  if(op==="confirm"&&live&&n.local===n.epoch)n.confirmed=n.epoch;
  if(op==="tick"&&n.tick<5)n.tick++;
  if(op==="recover"&&!n.done&&n.deadline>0&&n.deadline<=n.tick){n.ready=n.deadline+1;n.deadline=0;}
  if(op==="crash"){n.local=0;n.confirmed=0;}
  if(op==="complete"&&!n.done&&((live&&n.confirmed===n.epoch)||mut==="local-ack"&&n.local===n.epoch&&n.epoch||mut==="stale-ack"&&n.confirmed>0))n.done=true;
  transitions++;
  if(!s.done&&n.done&&(!live||s.confirmed!==s.epoch))violations++;
  if(op==="claim"&&n.epoch>s.epoch&&s.deadline!==0)violations++;
  if(op==="crash"&&(n.deadline!==s.deadline||n.epoch!==s.epoch||n.done!==s.done))violations++;
  const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["early-reclaim","local-ack","stale-ack"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("bridge model failed");
console.log(JSON.stringify({baseline,controls}));
