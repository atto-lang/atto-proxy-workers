// Finite abstract selection/dispatch model, three workers, two actor queues each.
const workers=3,actors=2;
let checks=0;const controls={"repeat-worker":0,"ignore-bound":0,"ignore-worker-cursor":0,"ignore-actor-cursor":0,"choose-idle":0};
function reference(q,wc,ac,k){
 const out=[];
 for(let d=1;d<=workers&&out.length<k;d++){
  const w=(wc+d)%workers;
  for(let a=1;a<=actors;a++){const i=(ac[w]+a)%actors;if(q[w][i]){out.push([w,i]);break;}}
 }
 return out;
}
function candidate(q,wc,ac,k,mut){
 const order=Array.from({length:workers},(_,i)=>(i+1+(mut==="ignore-worker-cursor"?workers-1:wc))%workers);
 const out=[];
 for(const w of order){
  if(mut!=="ignore-bound"&&out.length>=k)break;
  const aorder=Array.from({length:actors},(_,i)=>(i+1+(mut==="ignore-actor-cursor"?actors-1:ac[w]))%actors);
  for(const a of aorder){if(q[w][a]||mut==="choose-idle"){
   out.push([w,a]);if(mut!=="repeat-worker")break;
  }}
 }
 return out;
}
for(let mask=0;mask<64;mask++)for(let wc=0;wc<workers;wc++)for(let bits=0;bits<8;bits++)for(let k=0;k<=workers;k++){
 const q=Array.from({length:workers},(_,w)=>Array.from({length:actors},(_,a)=>!!(mask&(1<<(w*actors+a)))));
 const ac=Array.from({length:workers},(_,w)=>(bits>>w)&1),want=JSON.stringify(reference(q,wc,ac,k));
 checks++;
 if(JSON.stringify(candidate(q,wc,ac,k,""))!==want)throw Error("baseline mismatch");
 for(const m of Object.keys(controls))if(JSON.stringify(candidate(q,wc,ac,k,m))!==want)controls[m]++;
}
if(Object.values(controls).some(n=>!n))throw Error("negative control missed");
console.log(JSON.stringify({checks,violations:0,controls}));
