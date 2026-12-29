// Executable bounded abstract model; not Rust or cryptographic execution.
function verify(){
  // Bounded reference protocol, authentication and atomic durable commits assumed.
  // State: source phases 0 absent,1 admitted,2 DLQ issued,3 normal done,4 DLQ acked.
  // Destination phase 0 absent,1 reserved,2 committed. Ghost effect counts never reset.
  const N=3, CAP=2;
  const start={h:0,s:0,d:0,p:[0,0,0],q:[0,0,0],issued:[0,0,0],effects:[0,0,0]};
  const clone=x=>({h:x.h,s:x.s,d:x.d,p:x.p.slice(),q:x.q.slice(),issued:x.issued.slice(),effects:x.effects.slice()});
  const key=x=>JSON.stringify(x);
  function invariant(x){
    if(!(0<=x.d&&x.d<=x.s&&x.s<=x.h&&x.h<=N))return "watermark order";
    if(x.h-x.s>CAP||x.q.filter(Boolean).length>CAP)return "capacity";
    for(let i=0;i<N;i++){
      const n=i+1;
      if((n>x.h||n<=x.s)!==(x.p[i]===0))return "source retained interval";
      if(n<=x.d&&x.q[i])return "retired destination resurrected";
      if(x.effects[i]>1)return "duplicate committed effect";
      if(x.q[i]===2&&x.effects[i]!==1)return "committed row without effect";
      if(x.p[i]===4&&x.effects[i]!==1)return "ack without effect";
      if(n<=x.s&&x.issued[i]&&x.effects[i]!==1)return "retirement lost obligation";
      if(n<=x.d&&x.issued[i]&&x.effects[i]!==1)return "destination retired obligation";
    }
    return null;
  }
  function actions(x,m){
    const out=[];
    const add=(label,f)=>{const y=clone(x);f(y);out.push([label,y])};
    if(x.h<N&&x.h-x.s<CAP)add("admit",y=>{y.p[y.h++]=1});
    for(let i=0;i<N;i++){
      const n=i+1;
      if(x.p[i]===1){
        add("normal completion "+n,y=>{y.p[i]=3});
        add("DLQ issue "+n,y=>{y.p[i]=2;y.issued[i]=1});
      }
      // Old authenticated delivery can be replayed even after source retires.
      if(x.issued[i]&&(n>x.d||m==="no_replay_guard")&&(x.q[i]||x.q.filter(Boolean).length<CAP)){
        add("install "+n,y=>{if(!y.q[i])y.q[i]=1});
        add("commit "+n,y=>{if(y.q[i]!==2){y.q[i]=2;y.effects[i]++}});
      }
      if(x.p[i]===2&&x.q[i]===2)add("receipt ack "+n,y=>{y.p[i]=4});
    }
    for(let r=x.s+1;r<=x.h;r++){
      if(x.p.slice(x.s,r).every(p=>p===3||p===4||(m==="retire_pending"&&p===2))){
        add("source retire "+r,y=>{for(let j=y.s;j<r;j++)y.p[j]=0;y.s=r});
      }
    }
    // A valid authenticated certificate may carry any previously issued prefix.
    // Since source watermark is monotonic, every <= s was safe when certified.
    for(let r=1;r<=x.s;r++){
      if(r>x.d||m==="regress_watermark"){
        add("destination certificate "+r,y=>{for(let j=0;j<r;j++)y.q[j]=0;y.d=r});
      }
    }
    if(m==="unauthenticated_certificate"&&x.s<N){
      add("forged certificate "+(x.s+1),y=>{y.d=x.s+1;for(let j=0;j<y.d;j++)y.q[j]=0});
    }
    return out;
  }
  function explore(m){
    const seen=new Map([[key(start),null]]),queue=[start];let edges=0;
    for(let k=0;k<queue.length;k++){
      const x=queue[k];
      for(const [a,y] of actions(x,m)){
        edges++;
        let bad=invariant(y);
        if(y.d<x.d)bad="destination watermark regressed";
        if(y.s<x.s||y.h<x.h)bad="source watermark regressed";
        if(bad){
          const trace=[a];let id=key(x);while(seen.get(id)){const [parent,label]=seen.get(id);trace.unshift(label);id=parent}
          return {states:seen.size,edges,bad,trace};
        }
        const id=key(y);if(!seen.has(id)){seen.set(id,[key(x),a]);queue.push(y)}
      }
    }
    return {states:seen.size,edges};
  }
  const baseline=explore(null);
  if(baseline.bad)throw Error(JSON.stringify(baseline));
  const mutations={};
  for(const m of ["no_replay_guard","retire_pending","regress_watermark","unauthenticated_certificate"]){
    mutations[m]=explore(m);if(!mutations[m].bad)throw Error("undetected "+m);
  }
  return {baseline,mutations,bounds:{identities:N,capacity:CAP}};
}
console.log(JSON.stringify(verify(), null, 2));
