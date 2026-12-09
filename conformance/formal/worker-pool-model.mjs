// Abstract reservations, retirement, and monotonic worker identities.
const start={next:1,slots:[],reserved:0};
const cost=2,budget=4,max=3,idLimit=5;
const copy=s=>JSON.parse(JSON.stringify(s)),key=s=>JSON.stringify(s);
function verify(mut=""){
 const todo=[start],seen=new Set([key(start)]);let transitions=0,checks=0,violations=0;
 for(let i=0;i<todo.length;i++){
  const s=todo[i],ops=[["up",0],...Array.from({length:idLimit},(_,j)=>["send","drain","dispatch","expire","retire"].map(op=>[op,j+1])).flat()];
  for(const [op,id] of ops){
   const n=copy(s),slot=n.slots.find(x=>x.id===id),old=s.slots.find(x=>x.id===id);
   if(op==="up"&&n.next<=idLimit&&n.slots.length<max&&(mut==="ignore-budget"||n.reserved+cost<=budget)){
    const newId=mut==="reuse-id"?1:n.next;
    n.slots.push({id:newId,phase:"open",q:0});n.next++;n.reserved+=cost;
   }
   if(slot){
    if(op==="send"&&slot.phase==="open"&&slot.q<2)slot.q++;
    if(op==="drain"&&slot.phase==="open"){slot.phase="draining";if(mut==="refund-early")n.reserved-=cost;}
    if(op==="dispatch"&&slot.q>0)slot.q--;
    if(op==="expire"&&slot.phase==="draining"&&slot.q>0){slot.q=0;slot.phase="timeout";}
    if(slot.phase==="draining"&&slot.q===0)slot.phase="drained";
    if(op==="retire"&&(["drained","timeout"].includes(slot.phase)||mut==="retire-early")){
      n.slots=n.slots.filter(x=>x!==slot);n.reserved-=cost;
    }
   }
   transitions++;
   if(n.reserved!==n.slots.length*cost||n.reserved>budget||n.reserved<0||n.slots.length>max)violations++;
   if(new Set(n.slots.map(x=>x.id)).size!==n.slots.length||n.slots.some(x=>x.id>=n.next))violations++;
   if(op==="up"&&n.next!==s.next&&n.slots.at(-1).id!==s.next)violations++;
   if(op==="retire"&&old&&!n.slots.some(x=>x.id===id)&&!["drained","timeout"].includes(old.phase))violations++;
   if(!old&&op!=="up"&&key(n)!==key(s))violations++;
   if(n.slots.some(x=>x.q>2||(["timeout","drained"].includes(x.phase)&&x.q!==0)))violations++;
   checks++;
   const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
  }
 }
 return {states:seen.size,transitions,checks,violations};
}
const baseline=verify(),controls=Object.fromEntries(["ignore-budget","refund-early","reuse-id","retire-early"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("pool model or negative control failed");
console.log(JSON.stringify({baseline,controls}));
