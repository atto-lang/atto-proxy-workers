//! Trusted local adapter to the existing durable inbox. It never treats
//! a handler result as an authenticated destination receipt. Reassignment
//! remains governed by the inbox's recovery sweep, retry policy and epochs.
use crate::Inbox;
use atto_proxy::{executor::{Producer,Completion,ExecutorError},host::Message};
use rusqlite::{params,OptionalExtension,Result,TransactionBehavior};

/// A committed normal delivery claim. No public constructor; not a wire token.
pub struct WorkerClaim{key:String,epoch:i64,payload:Vec<u8>}
/// Local correlation handle, NOT durable authority to commit side effects.
pub struct WorkerAttempt{key:String,epoch:i64,request:u64,producer:Producer}
#[derive(Debug,PartialEq,Eq)]
pub struct SubmitFailure{pub key:String,pub epoch:i64,pub error:ExecutorError}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum AttemptState{
    Live,Expired,AwaitingRetry,Completed,DeadLetter,Superseded,Missing,
}
impl WorkerClaim{
    pub fn key(&self)->&str{&self.key}
    pub fn epoch(&self)->i64{self.epoch}
    /// The payload is already committed in SQLite. If admission fails, keep
    /// the durable lease intact; the normal expiry sweep decides recovery.
    /// Caller supplies a fresh nonzero monotonically increasing local ID.
    /// A successful submission is not durable completion.
    pub fn submit(self,producer:&Producer,request:u64)->std::result::Result<WorkerAttempt,SubmitFailure>{
        let Self{key,epoch,payload}=self;
        if let Err(error)=producer.send(Message{request:Some(request),bytes:payload}){
            return Err(SubmitFailure{key,epoch,error});
        }
        Ok(WorkerAttempt{key,epoch,request,producer:producer.clone()})
    }
}
impl WorkerAttempt{
    pub fn key(&self)->&str{&self.key}
    pub fn epoch(&self)->i64{self.epoch}
    pub fn request(&self)->u64{self.request}
    pub fn matches_completion(&self,completion:&Completion)->bool{
        self.producer.matches_completion(self.request,completion)
    }
}
impl Inbox{
    /// Targeted recovery-aware claim, not a bypass of scheduler reservation.
    /// Use only with the existing coordinator's trusted time and recovery
    /// sweep. Do not mix with legacy immediate-reclaim callers.
    pub fn claim_for_worker(&mut self,key:&str,now:i64,ttl:i64)->Result<Option<WorkerClaim>>{
        Ok(self.claim_recovered(key,now,ttl)?.map(|(epoch,payload)|
            WorkerClaim{key:key.to_owned(),epoch,payload}))
    }
    /// Inspect an exact persisted attempt after disconnect, timeout, or crash.
    /// Advances the existing trusted clock in the same transaction; never
    /// grants a lease, clears a reservation, or acknowledges completion.
    /// Missing includes retired rows; it is not proof that replay is safe.
    pub fn inspect_worker_attempt(&mut self,key:&str,epoch:i64,now:i64)->Result<Option<AttemptState>>{
        if epoch<=0||now<0{return Ok(None)}
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx,now)?{return Ok(None)}
        let row:Option<(i64,i64,i64)>=tx.query_row(
            "SELECT epoch,done,deadline FROM inbox WHERE id=?",
            params![key],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let state=match row{
            None=>AttemptState::Missing,
            Some((e,_,_)) if e!=epoch=>AttemptState::Superseded,
            Some((_,1,_))=>AttemptState::Completed,
            Some((_,2|3,_))=>AttemptState::DeadLetter,
            Some((_,0,0))=>AttemptState::AwaitingRetry,
            Some((_,0,deadline)) if deadline>now=>AttemptState::Live,
            Some((_,0,deadline)) if deadline>0=>AttemptState::Expired,
            _=>return Err(rusqlite::Error::InvalidQuery),
        };
        tx.commit()?;
        Ok(Some(state))
    }
}
