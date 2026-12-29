// Bounded reference model: two supervisor identities, three generations,
// one actor slot with reuse; replacement requires terminal drain.
const initial={g:[1,1],phase:["open","open"],q:[0,0],live:[false,false]};
const ops=["register","close","dispatch","timeout","replace"];
const copy=s=>JSON.parse(JSON.stringify(s));
const key=s=>JSON.stringify(s);
function verify(mut=""){
 let todo=[initial],seen=new Set([key(initial)]),transitions=0,refChecks=0,violations=0;
 for(let i=0;i<todo.length;i++){
  const s=todo[i];
  for(let dst=0;dst<2;dst++){
   for(let owner=0;owner<2;owner++)for(let g=1;g<=3;g++){
    const want=dst===owner&&g===s.g[dst]&&s.live[dst]&&s.phase[dst]==="open";
    const got=(mut==="ignore-owner"||dst===owner)&&(mut==="ignore-generation"||g===s.g[dst])&&s.live[dst]&&s.phase[dst]==="open";
    refChecks++;if(got!==want)violations++;
    if(got&&s.q[dst]<2){const n=copy(s);n.q[dst]++;const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}}
   }
   for(const op of ops){
    const n=copy(s),p=s.phase[dst];
    if(op==="register"&&p==="open")n.live[dst]=true;
    if(op==="close"&&p==="open")n.phase[dst]="draining";
    if(op==="dispatch"&&s.q[dst]>0)n.q[dst]--;
    if(op==="timeout"&&p==="draining"&&s.q[dst]>0){n.q[dst]=0;n.phase[dst]="timeout";}
    if(n.phase[dst]==="draining"&&n.q[dst]===0)n.phase[dst]="drained";
    if(op==="replace"&&s.g[dst]<3&&(["drained","timeout"].includes(p)||mut==="early-replace")){n.g[dst]++;n.phase[dst]="open";n.q[dst]=0;n.live[dst]=false;}
    transitions++;
    if(n.g[dst]!==s.g[dst]&&!["drained","timeout"].includes(p))violations++;
    if(n.g[dst]<s.g[dst]||n.q[dst]>2)violations++;
    const k=key(n);if(!seen.has(k)){seen.add(k);todo.push(n);}
   }
  }
 }
 return {states:seen.size,transitions,refChecks,violations};
}
const baseline=verify(),controls=Object.fromEntries(["ignore-owner","ignore-generation","early-replace"].map(m=>[m,verify(m)]));
if(baseline.violations||Object.values(controls).some(x=>!x.violations))throw Error("supervisor invariant or control failed");
console.log(JSON.stringify({baseline,controls}));
