// Bounded lease accounting and concurrent admission reference model.
const start={q:[],active:null,result:false,accepted:0,finished:0,charge:0,high:0};
const key=s=>JSON.stringify(s),copy=s=>JSON.parse(key(s));
const budget=3;
function verify(mut=""){
 const todo=[start],seen=new Set([key(start)]);let transitions=0,violations=0;
 for(let i=0;i<todo.length;i++){
  const s=todo[i];
  for(const op of ["send1","send2","send3","start","finish","collect","duplicate","cancel"]){
   const n=copy(s);const charge=()=>n.q.reduce((a,b)=>a+b.size,0)+(n.active?.size??0);
   if(op.startsWith("send")&&n.accepted<4&&n.q.length<2){
    const size=Number(op.at(-1)),cost=mut==="ignore-active"?n.q.reduce((a,b)=>a+b.size,0):n.charge;
    if(cost+size<=budget){n.high++;n.accepted++;n.q.push({id:n.high,size,cancel:false});n.charge+=size;}
   }
   if(op==="start"&&!n.result&&n.q.length&&(!n.active||mut==="reenter")){n.active=n.q.shift();if(mut==="refund-start")n.charge-=n.active.size;}
   if(op==="cancel"&&n.active)n.active.cancel=true;
   if(op==="finish"&&n.active){if(mut!=="refund-start")n.charge-=n.active.size;n.active=null;n.result=true;n.finished++;}
   if(op==="collect")n.result=false;
   if(op==="duplicate"&&mut==="forget-watermark"&&n.q.length<2&&n.accepted<4&&n.charge<budget){n.q.push({id:n.high,size:1,cancel:false});n.charge++;n.accepted++;}
   transitions++;
   const ids=[...n.q.map(x=>x.id),...(n.active?[n.active.id]:[])];
   if(n.charge!==charge()||n.charge<0||n.charge>budget||n.accepted!==n.finished+n.q.length+Number(!!n.active)||n.active&&n.result||new Set(ids).size!==ids.length||ids.some(id=>id<=0)||op==="duplicate"&&n.accepted!==s.accepted)violations++;
   const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
  }
 }
 return {states:seen.size,transitions,violations};
}
const baseline=verify(),controls=Object.fromEntries(["ignore-active","refund-start","reenter","forget-watermark"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("mailbox invariant or negative control failed");
console.log(JSON.stringify({baseline,controls}));
