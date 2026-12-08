function verify(mutant=false){
 let histories=0,transitions=0,violations=0;
 for(let code=0;code<8**6;code++){
  let n=code,limit=4,q=0,held=0,charged=0,live=true,bad=false;
  for(let step=0;step<6;step++){
   let op=n%8;n=Math.floor(n/8);
   if(op<2){let size=op+1;if(live&&q===0&&charged+size<=limit){q=size;charged+=size;}}
   else if(op===2&&live&&q&&held===0){held=q;q=0;if(mutant)charged-=held;}
   else if(op===3&&held){if(!mutant)charged-=held;held=0;}
   else if(op===4&&live){charged-=q;q=0;}
   else if(op===5&&live){charged-=q;q=0;live=false;}
   else if(op>=6){let proposed=op===6?1:4;if(charged<=proposed)limit=proposed;}
   if(charged!==q+held||charged>limit||charged<0)bad=true;
   transitions++;
  }
  histories++;if(bad)violations++;
 }
 return {histories,transitions,violations};
}
const good=verify(),bad=verify(true);
if(good.violations||!bad.violations)throw Error('model controls failed');
console.log(JSON.stringify({good,bad}));
