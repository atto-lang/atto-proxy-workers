// Explicit interleavings of two workers and a coalesced capacity-one wake.
// Scan each result slot, then atomically consume a wake or park.
const start={phase:[0,0],wake:false,scan:0,park:false,collected:0};
// worker phases: 0 running, 1 result published / notify pending,
// 2 result published / notified, 3 collected / notify pending, 4 collected.
const key=s=>JSON.stringify(s),copy=s=>JSON.parse(key(s));
function verify(mut=""){
 const todo=[start],seen=new Set([key(start)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++){
  const s=todo[i];
  for(const op of ["publish0","publish1","notify0","notify1","scan","wait"]){
   const n=copy(s),w=Number(op.at(-1));
   if(op.startsWith("publish")&&n.phase[w]===0){
    if(mut==="notify-before-publish"){n.phase[w]=2;n.wake=false;}else n.phase[w]=1;
   }
   if(op.startsWith("notify")&&[1,3].includes(n.phase[w])){
    n.phase[w]=n.phase[w]===1?2:4;
    if(mut!=="drop-wake"){n.wake=true;if(n.park){n.park=false;n.wake=false;n.scan=0;}}
   }
   if(op==="scan"&&!n.park&&n.scan<2){
    const j=n.scan;
    if([1,2].includes(n.phase[j])){n.phase[j]=n.phase[j]===1?3:4;n.collected++;n.scan=0;}
    else n.scan++;
   }
   if(op==="wait"&&!n.park&&n.scan===2&&n.collected<2){
    if(n.wake&&mut!=="ignore-buffered"){n.wake=false;n.scan=0;}
    else{n.wake=false;n.park=true;}
   }
   transitions++;
   // A parked waiter may have a result awaiting notification, but not
   // an already-notified uncollected result without a pending wake.
   if(n.park&&n.phase.includes(2)&&!n.phase.includes(1)&&!n.phase.includes(3)&&!n.wake)violations++;
   if(n.collected!==n.phase.filter(v=>v>=3).length)violations++;
   const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
  }
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["drop-wake","ignore-buffered","notify-before-publish"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("wake model or negative control failed");
console.log(JSON.stringify({baseline,controls}));
