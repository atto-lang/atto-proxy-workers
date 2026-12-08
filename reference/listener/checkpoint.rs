//! Authenticated lower-bound checkpoints. External freshness and storage are
//! operator responsibilities. Checked open activates a local mandatory gate.
use crate::receipt::ReceiptPolicy;
use hmac::{Hmac,Mac};
use sha2::Sha256;
const SOURCE:&[u8]=b"atto.listener.checkpoint.source.v1\0";
const DESTINATION:&[u8]=b"atto.listener.checkpoint.destination.v1\0";
fn valid_source(v:[i64;4])->bool{v[2]>=0&&v[2]<=v[1]&&v[1]<=v[0]&&v[3]>=0}
fn mac<const N:usize>(domain:&[u8],policy:&ReceiptPolicy,secret:&[u8;32],values:[i64;N])->Hmac<Sha256>{
    let mut m=Hmac::<Sha256>::new_from_slice(secret).expect("fixed key");
    m.update(domain);m.update(&policy.source);m.update(&policy.destination);
    for v in values {m.update(&v.to_be_bytes());}
    m
}
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct SourceCheckpoint {pub values:[i64;4],pub tag:[u8;32]}
impl SourceCheckpoint{
    pub(crate) fn sign(policy:&ReceiptPolicy,secret:&[u8;32],values:[i64;4])->Option<Self>{
        if !valid_source(values)||!policy.matches_key(secret){return None;}
        Some(Self{values,tag:mac(SOURCE,policy,secret,values).finalize().into_bytes().into()})
    }
    pub(crate) fn accepts(&self,policy:&ReceiptPolicy,secret:&[u8;32],current:[i64;4])->bool{
        valid_source(self.values)&&valid_source(current)&&policy.matches_key(secret)&&mac(SOURCE,policy,secret,self.values).verify_slice(&self.tag).is_ok()
        &&current.iter().zip(self.values.iter()).all(|(c,m)|c>=m)
    }
}
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct DestinationCheckpoint{pub values:[i64;1],pub tag:[u8;32]}
impl DestinationCheckpoint{
    pub(crate) fn sign(policy:&ReceiptPolicy,secret:&[u8;32],values:[i64;1])->Option<Self>{
        if values[0]<0||!policy.matches_key(secret){return None;}
        Some(Self{values,tag:mac(DESTINATION,policy,secret,values).finalize().into_bytes().into()})
    }
    pub(crate) fn accepts(&self,policy:&ReceiptPolicy,secret:&[u8;32],current:[i64;1])->bool{
        self.values[0]>=0&&current[0]>=self.values[0]&&policy.matches_key(secret)&&mac(DESTINATION,policy,secret,self.values).verify_slice(&self.tag).is_ok()
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    fn hex(b:&[u8])->String{b.iter().map(|x|format!("{x:02x}")).collect::<Vec<_>>().join("")}
    #[test]
    fn malformed_gate_roster_never_authorizes() {
        for rows in ["", "(1,0),(1,1)", "(1,0),(2,0)", "(1,1),(1,1)", "(1.0,1)", "(1,'1')", "(1,NULL)", "(1,2)"] {
            let mut db=rusqlite::Connection::open_in_memory().unwrap();
            db.execute_batch("CREATE TABLE checkpoint_open_gate(singleton,required);").unwrap();
            if !rows.is_empty() {
                db.execute_batch(&format!("INSERT INTO checkpoint_open_gate VALUES {rows};")).unwrap();
            }
            let tx=db.transaction().unwrap();
            assert!(guard_live_handle(&tx,false).is_err(),"{rows}");
            assert!(guard_live_handle(&tx,true).is_err(),"{rows}");
            assert!(enforce_open_gate(&tx,Some(true)).is_err(),"{rows}");
            tx.rollback().unwrap();
        }
    }
    #[test]
    fn independent_checkpoint_vectors(){
        let key=std::array::from_fn(|i|i as u8);let policy=ReceiptPolicy::new([83;32],[68;32],&key);
        for (values,want) in [([0,0,0,0],"0823d2042267ae470787460dbf834d7c1c5dc757c6204a6b7409c956bfb735ab"),([10,8,7,99],"0ab2b6a66f58d9660af72acc7b8a5c0ce8915a6d68907617b88dfe61e1f3c279"),([i64::MAX;4],"5b3d0e35165974a14e7c1b9cbd24a2ec20712725ba0c33a805a5bd71e2ac4f23")]{
            let cp=SourceCheckpoint::sign(&policy,&key,values).unwrap();assert_eq!(hex(&cp.tag),want);assert!(cp.accepts(&policy,&key,values));
        }
        for (value,want) in [(0,"b88f5ef3517248e63caf9b5b4608641969932e6f72822cf1bcf967656789e38a"),(i64::MAX,"5f246f05e3857843e3f3ddfca68165071c3cb9d264c55106e1de065f72f145aa")]{
            let cp=DestinationCheckpoint::sign(&policy,&key,[value]).unwrap();assert_eq!(hex(&cp.tag),want);assert!(cp.accepts(&policy,&key,[value]));
        }
    }
}

// Called inside the same immediate transaction as open-time state validation.
// Offline activation: old processes must already be stopped.
pub(crate) fn enforce_open_gate(tx:&rusqlite::Transaction<'_>,evidence:Option<bool>)->rusqlite::Result<()>{
    let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='checkpoint_open_gate')",[],|r|r.get(0))?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS checkpoint_open_gate(singleton INTEGER PRIMARY KEY CHECK(singleton=1), required INTEGER NOT NULL CHECK(typeof(required)='integer' AND required IN (0,1)));")?;
    if !exists {tx.execute("INSERT INTO checkpoint_open_gate VALUES(1,0)",[])?;}
    let required:i64=tx.query_row("SELECT g.required FROM checkpoint_open_gate AS g WHERE g.singleton=1 AND typeof(g.singleton)='integer' AND typeof(g.required)='integer' AND g.required IN (0,1) AND (SELECT COUNT(*) FROM checkpoint_open_gate)=1",[],|r|r.get(0))?;
    match (required,evidence){
        (0,None)=>Ok(()),
        (0|1,Some(true))=>{
            if tx.execute("UPDATE checkpoint_open_gate SET required=1 WHERE singleton=1 AND required IN (0,1)",[])?!=1{return Err(rusqlite::Error::InvalidQuery);}
            Ok(())
        }
        _=>Err(rusqlite::Error::InvalidQuery)
    }
}

// A handle opened before activation is no longer authorized once the flag commits.
// Call inside the same transaction (or read snapshot) as the operation.
// Missing/invalid/reset gate fails closed; external anchor freshness is separate.
pub(crate) fn guard_live_handle(tx:&rusqlite::Transaction<'_>,checked:bool)->rusqlite::Result<()> {
    let required:i64=tx.query_row("SELECT g.required FROM checkpoint_open_gate AS g WHERE g.singleton=1 AND typeof(g.singleton)='integer' AND typeof(g.required)='integer' AND g.required IN (0,1) AND (SELECT COUNT(*) FROM checkpoint_open_gate)=1",[],|r|r.get(0))?;
    match (required,checked) {
        (0,false)|(1,true)=>Ok(()),
        _=>Err(rusqlite::Error::InvalidQuery)
    }
}
