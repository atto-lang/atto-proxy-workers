function verify(mutant=false){
let histories=0,transitions=0,violations=0;
for(let code=0;code<65536;code++){
let n=code,state=0,wins=0;const read=[-1,-1];let bad=false;
for(let step=0;step<8;step++){
const op=n%4;n=Math.floor(n/4);const actor=op%2;
if(op<2){read[actor]=state;}else if(read[actor]!==-1){
const old=state;const expected=0;const success=mutant?read[actor]===expected:state===expected;
if(success){state=actor+1;wins++;}
if(old!==0&&state!==old)bad=true;
if(wins>1)bad=true;
read[actor]=-1;
}
transitions++;
}
histories++;if(bad)violations++;
}
return {histories,transitions,violations};
}
const good=verify(),bad=verify(true);
if(good.violations!==0||bad.violations===0)throw Error('model control failed');
console.log(JSON.stringify({good,bad}));
