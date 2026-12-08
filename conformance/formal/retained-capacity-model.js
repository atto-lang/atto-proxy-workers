function check(mutant){
 let histories=0,transitions=0,violations=0;
 for(let i=0;i<8**6;i++){
 let q=[null,null],cap=3,bytes=0,retained=0,n=i,bad=false;
 for(let k=0;k<6;k++){
 let op=n%8;n=Math.floor(n/8);
 let a=op%2;
 if(op<4){let len=op<2?1:0,alloc=op<2?2:3;
  if(q[a]===null&&retained+(mutant?len:alloc)<=cap){q[a]=[len,alloc];bytes+=len;retained+=alloc;}
 }else if(op<6){if(q[a]){bytes-=q[a][0];retained-=q[a][1];q[a]=null;}}
 else {let limit=a?3:1;if(retained<=limit)cap=limit;}
 let expected=q.reduce((s,v)=>s+(v?v[0]:0),0),expectedCapacity=q.reduce((s,v)=>s+(v?v[1]:0),0);
 if(bytes!==expected||retained!==expectedCapacity||bytes>retained||retained>cap||bytes<0)bad=true;
 transitions++;
 }
 histories++;if(bad)violations++;
 }
 return {histories,transitions,violations};
}
const baseline=check(false),mutation=check(true);
if(baseline.violations||!mutation.violations)throw Error('control failed');
console.log(JSON.stringify({baseline,mutation}));
