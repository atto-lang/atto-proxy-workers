// Abstract arithmetic refinement; not compiled Rust or SQLite execution.
function verify(){
 const M=(1n<<63n)-1n;let comparisons=0;const mutants={ignoreBudget:0,skipPending:0,skipFirst:0,overflow:0};const offsets=[0n,1n,2n,3n,254n,255n,256n,257n,300n];
 function impl(f,t,b,rows,m){
   if(t<=0n||t<f||b<=0)return null;
   const limit=m==="overflow"?BigInt.asIntN(64,f+256n):f+256n>M?M:f+256n;
   let end=t<limit?t:limit;if(end===f)return f;
   let remaining=b;
   for(const r of rows){
    if(r.seq<=f||r.seq>end)continue;
    if((!r.committed&&m!=="skipPending")||(r.cost>remaining&&m!=="ignoreBudget")){
      if(m==="skipFirst")continue;
      end=r.seq-1n;break;
    }
    remaining-=r.cost;
   }
   return end===f?null:end;
 }
 function oracle(f,t,b,rows){
   if(t<=0n||t<f||b<=0)return null;if(t===f)return f;
   let best=f;
   for(let n=f+1n;n<=t&&n<=M&&n-f<=256n;n++){
     const prefix=rows.filter(r=>r.seq>f&&r.seq<=n);
     if(prefix.some(r=>!r.committed)||prefix.reduce((v,r)=>v+r.cost,0)>b)break;
     best=n;
   }
   return best===f?null:best;
 }
 for(const f of [0n,1n,255n,M-300n,M-2n,M-1n,M]){
  const seqs=[1n,2n,4n,255n,256n,257n].map(v=>v+f).filter(v=>v<=M);
  for(const mask of [0,1,2,3,5,7,11,15,31,63])for(const pending of [-1,0,1,2,3,4,5]){
   const rows=seqs.flatMap((seq,i)=>(mask&(1<<i))?[{seq,cost:39+i*7,committed:i!==pending}]:[]);
   for(const off of offsets){const t=f+off>M?M:f+off;
    for(const b of [0,1,38,39,40,45,46,80,100,200,1024]){
      const expected=oracle(f,t,b,rows),got=impl(f,t,b,rows);
      if(got!==expected)throw Error("baseline mismatch");
      for(const m of Object.keys(mutants))mutants[m]+=Number(impl(f,t,b,rows,m)!==expected);
      comparisons++;
    }
   }
  }
 }
 if(Object.values(mutants).some(v=>!v))throw Error("undetected mutant");
 return {comparisons,mutants};
}
console.log(JSON.stringify(verify()));
