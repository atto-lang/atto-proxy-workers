// Enumerate independent settlement conditions, not a destination liveness proof.
const names=["currentEpoch","live","grantLive","binding","payload","receipt","pending"];
let checks=0;const controls=Object.fromEntries(names.map(k=>[k,0]));
for(let mask=0;mask<128;mask++){
 const state=Object.fromEntries(names.map((k,i)=>[k,!!(mask&(1<<i))]));
 const expected=names.every(k=>state[k]);
 const implementation=state.currentEpoch&&state.live&&state.grantLive&&state.binding&&state.payload&&state.receipt&&state.pending;
 if(expected!==implementation)throw Error("baseline mismatch");
 checks++;
 for(const mutant of names)if(names.filter(k=>k!==mutant).every(k=>state[k])!==expected)controls[mutant]++;
}
if(Object.values(controls).some(x=>!x))throw Error("undetected control");
console.log(JSON.stringify({checks,controls}));
