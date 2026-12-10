//! Trusted local adapter to the existing durable inbox. It never treats
//! a handler result as an authenticated destination receipt. Reassignment
//! remains governed by the inbox's recovery sweep, retry policy and epochs.
use crate::Inbox;
use atto_proxy::{executor::{Producer,Completion,ExecutorError},host::Message};
use rusqlite::{params,OptionalExtension,Result,TransactionBehavior,Transaction};
use hmac::{Hmac,Mac};
use sha2::{Sha256,Digest};
use crate::receipt::ReceiptPolicy;

const ADD_EPOCH:&str="ALTER TABLE inbox ADD COLUMN worker_binding_epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(worker_binding_epoch)='integer' AND worker_binding_epoch>=0 AND worker_binding_epoch<=epoch)";
const ADD_BINDING:&str="ALTER TABLE inbox ADD COLUMN worker_binding BLOB CHECK(worker_binding IS NULL OR (typeof(worker_binding)='blob' AND length(worker_binding)=56))";
const INDEX:&str="CREATE UNIQUE INDEX IF NOT EXISTS inbox_worker_request ON inbox(substr(worker_binding,1,32)) WHERE worker_binding IS NOT NULL";
const INVALID:&str="SELECT EXISTS(SELECT 1 FROM inbox WHERE typeof(worker_binding_epoch)!='integer' OR worker_binding_epoch<0 OR worker_binding_epoch>epoch OR (worker_binding_epoch=0)!=(worker_binding IS NULL) OR (worker_binding IS NOT NULL AND (typeof(worker_binding)!='blob' OR length(worker_binding)!=56)))";
const BIND:&str="UPDATE inbox SET worker_binding_epoch=epoch,worker_binding=?1 WHERE id=?2 AND epoch=?3 AND done=0 AND deadline>?4 AND payload=?5 AND worker_binding_epoch<epoch AND NOT EXISTS(SELECT 1 FROM inbox WHERE worker_binding IS NOT NULL AND substr(worker_binding,1,32)=substr(?1,1,32))";

/// Offline migration, like the existing inbox schema migrations. Store one
/// fixed-size binding per retained inbox row; no independent unbounded table.
pub(crate) fn install_binding_schema(tx:&Transaction<'_>)->Result<()>{
    let has_epoch:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='worker_binding_epoch')",[],|r|r.get(0))?;
    let has_binding:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='worker_binding')",[],|r|r.get(0))?;
    match (has_epoch,has_binding){
        (false,false)=>{tx.execute_batch(ADD_EPOCH)?;tx.execute_batch(ADD_BINDING)?;},
        (true,true)=>{},
        _=>return Err(rusqlite::Error::InvalidQuery),
    }
    if tx.query_row(INVALID,[],|r|r.get::<_,bool>(0))?{return Err(rusqlite::Error::InvalidQuery)}
    tx.execute_batch(INDEX)?;
    Ok(())
}
pub enum BoundSubmission{
    Rejected,
    Admitted(WorkerAttempt),
    LocalRejected(SubmitFailure),
}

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
    fn submit(self,producer:&Producer,request:u64)->std::result::Result<WorkerAttempt,SubmitFailure>{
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
    /// Persist the exact attempt binding before local submission. Time must
    /// come from the trusted coordinator, not a producer. This is not atomic
    /// with an in-memory send: after commit, crash or failure conservatively
    /// leaves the binding and lease in place for normal expiry recovery.
    /// No duplicate binding in the same epoch, even after local rejection.
    pub fn submit_worker_claim(&mut self,claim:WorkerClaim,producer:&Producer,request:u64,now:i64)->Result<BoundSubmission>{
        if request==0||now<0{return Ok(BoundSubmission::Rejected)}
        let binding=producer.durable_binding(request);
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx,now)?{return Ok(BoundSubmission::Rejected)}
        let n=tx.execute(BIND,params![&binding[..],&claim.key,claim.epoch,now,&claim.payload])?;
        tx.commit()?;
        if n!=1{return Ok(BoundSubmission::Rejected)}
        Ok(match claim.submit(producer,request){
            Ok(attempt)=>BoundSubmission::Admitted(attempt),
            Err(failure)=>BoundSubmission::LocalRejected(failure),
        })
    }
    /// Read the exact latest retained binding, including an expired attempt.
    /// This is reconciliation evidence, not proof of admission or execution.
    pub fn worker_binding(&mut self,key:&str,epoch:i64)->Result<Option<[u8;56]>>{
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.1)?;
        let value:Option<Vec<u8>>=tx.query_row(
            "SELECT worker_binding FROM inbox WHERE id=? AND worker_binding_epoch=? AND worker_binding IS NOT NULL",
            params![key,epoch],|r|r.get(0)).optional()?;
        let value=value.map(|v|v.try_into().map_err(|_|rusqlite::Error::InvalidQuery)).transpose()?;
        tx.commit()?;
        Ok(value)
    }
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

// Normal grants and receipts are distinct from dead-letter authorization.
const NORMAL_GRANT:&str="SELECT payload,deadline,worker_binding FROM inbox WHERE id=? AND epoch=? AND done=0 AND deadline>? AND worker_binding_epoch=epoch AND worker_binding IS NOT NULL";
const NORMAL_SETTLE:&str="UPDATE inbox SET done=1 WHERE id=?1 AND epoch=?2 AND done=0 AND deadline>?3 AND deadline>=?4 AND worker_binding_epoch=epoch AND worker_binding=?5 AND payload=?6";
const AUTH:&[u8]=b"atto.listener.normal.delivery.v1\0";
const RECEIPT:&[u8]=b"atto.listener.normal.receipt.v1\0";
/// Authenticated attempt snapshot. This is not a destination-side effect
/// fence; a trusted adapter must enforce key dedup and current authority.
pub struct NormalGrant{
    source:[u8;32],destination:[u8;32],key:String,epoch:i64,deadline:i64,
    binding:[u8;56],payload:Vec<u8>,tag:[u8;32],
}
pub struct NormalReceipt([u8;32]);
impl NormalGrant{
    fn issue(policy:&ReceiptPolicy,secret:&[u8;32],key:String,epoch:i64,deadline:i64,binding:[u8;56],payload:Vec<u8>)->Self{
        let mut g=Self{source:policy.source,destination:policy.destination,key,epoch,deadline,binding,payload,tag:[0;32]};
        g.tag=g.mac(AUTH,secret).finalize().into_bytes().into();g
    }
    pub fn key(&self)->&str{&self.key}
    pub fn epoch(&self)->i64{self.epoch}
    pub fn deadline(&self)->i64{self.deadline}
    pub fn binding(&self)->&[u8;56]{&self.binding}
    pub fn payload(&self)->&[u8]{&self.payload}
    fn mac(&self,domain:&[u8],secret:&[u8;32])->Hmac<Sha256>{
        let mut m=Hmac::<Sha256>::new_from_slice(secret).expect("fixed key");
        m.update(domain);m.update(&self.source);m.update(&self.destination);
        m.update(&(self.key.len() as u64).to_be_bytes());m.update(self.key.as_bytes());
        m.update(&self.epoch.to_be_bytes());m.update(&self.deadline.to_be_bytes());
        m.update(&self.binding);m.update(&Sha256::digest(&self.payload));m
    }
    fn authorized(&self,policy:&ReceiptPolicy,secret:&[u8;32])->bool{
        self.epoch>0&&self.deadline>0&&self.source==policy.source&&self.destination==policy.destination&&policy.matches_key(secret)
            &&self.mac(AUTH,secret).verify_slice(&self.tag).is_ok()
    }
    /// Trusted destination adapter must invoke this ONLY after committing its
    /// durable, deduplicated effect. Signing does not itself commit an effect.
    pub fn sign_committed_receipt(&self,source:[u8;32],destination:[u8;32],secret:&[u8;32])->Option<NormalReceipt>{
        if !self.authorized(&ReceiptPolicy::new(source,destination,secret),secret){return None}
        Some(NormalReceipt(self.mac(RECEIPT,secret).finalize().into_bytes().into()))
    }
}
impl Inbox{
    /// Issue an authorization for the exact current bound epoch and payload.
    /// Trusted coordinator time must be comparable with destination time.
    pub fn authorize_normal_worker(&mut self,key:&str,epoch:i64,now:i64,secret:&[u8;32])->Result<Option<NormalGrant>>{
        if epoch<=0||now<0{return Ok(None)}
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else{return Ok(None)};
        if !policy.matches_key(secret)||!Self::observe(&tx,now)?{return Ok(None)}
        let row:Option<(Vec<u8>,i64,Vec<u8>)>=tx.query_row(NORMAL_GRANT,params![key,epoch,now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let grant=match row{
            None=>None,
            Some((payload,deadline,binding))=>Some(NormalGrant::issue(&policy,secret,key.to_owned(),epoch,deadline,
                binding.try_into().map_err(|_|rusqlite::Error::InvalidQuery)?,payload)),
        };
        tx.commit()?;Ok(grant)
    }
    /// Validate receipt and current persisted attempt in one transaction.
    /// A legacy complete() cannot settle a row after any worker binding.
    pub fn confirm_normal_worker(&mut self,g:&NormalGrant,r:&NormalReceipt,now:i64,secret:&[u8;32])->Result<bool>{
        if now<0||now>=g.deadline{return Ok(false)}
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else{return Ok(false)};
        if !g.authorized(&policy,secret)||!g.mac(RECEIPT,secret).verify_slice(&r.0).is_ok()||!Self::observe(&tx,now)?{return Ok(false)}
        let ok=tx.execute(NORMAL_SETTLE,params![g.key(),g.epoch(),now,g.deadline(),&g.binding()[..],g.payload()])?==1;
        tx.commit()?;Ok(ok)
    }
}

// Dedicated reference effect store; no DLQ namespace reuse.
const DEST_SCHEMA:&str="CREATE TABLE normal_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),tick INTEGER NOT NULL CHECK(typeof(tick)='integer' AND tick>=0)); INSERT INTO normal_clock VALUES(1,0); CREATE TABLE normal_effect(id TEXT PRIMARY KEY,digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32),epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),binding BLOB NOT NULL CHECK(typeof(binding)='blob' AND length(binding)=56),committed INTEGER NOT NULL CHECK(typeof(committed)='integer' AND committed IN (0,1)));";
const DEST_ADVANCE:&str="UPDATE normal_clock SET tick=?1 WHERE singleton=1 AND tick<=?1";
const DEST_APPLY:&str="INSERT INTO normal_effect(id,digest,epoch,binding,committed) SELECT ?1,?2,?3,?4,?5 WHERE EXISTS(SELECT 1 FROM normal_effect WHERE id=?1) OR ((SELECT count(*) FROM normal_effect)<?6 AND length(CAST(?1 AS BLOB))+96<=?7-(SELECT coalesce(sum(length(CAST(id AS BLOB))+96),0) FROM normal_effect)) ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch,binding=excluded.binding,committed=max(normal_effect.committed,excluded.committed) WHERE normal_effect.digest=excluded.digest AND excluded.epoch>=normal_effect.epoch AND (excluded.epoch>normal_effect.epoch OR excluded.binding=normal_effect.binding)";
/// The committed row is the entire reference effect. An external effect
/// must use its own equivalent transactional fence/dedup contract.
/// Clocks must be trusted and comparable, and both stores must be
/// protected against rollback. No retirement; full capacity fails closed.
pub struct NormalDestination{
    db:rusqlite::Connection,policy:ReceiptPolicy,max_rows:i64,max_bytes:i64,
}
impl NormalDestination{
    fn connect(path:&std::path::Path)->Result<rusqlite::Connection>{
        let db=rusqlite::Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.execute_batch("PRAGMA synchronous=FULL;")?;Ok(db)
    }
    fn policy_valid(source:[u8;32],destination:[u8;32],max_rows:i64,max_bytes:i64)->bool{
        source!=[0;32]&&destination!=[0;32]&&source!=destination&&max_rows>0&&max_bytes>0
    }
    /// Explicit provisioning avoids silently resetting a missing database.
    pub fn provision(path:impl AsRef<std::path::Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64)->Result<Self>{
        if !Self::policy_valid(source,destination,max_rows,max_bytes){return Err(rusqlite::Error::InvalidQuery)}
        let path=path.as_ref();
        std::fs::OpenOptions::new().write(true).create_new(true).open(path).map_err(|_|rusqlite::Error::InvalidQuery)?;
        let mut db=Self::connect(path)?;
        let policy=ReceiptPolicy::new(source,destination,secret);
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(DEST_SCHEMA)?;
        tx.execute_batch("CREATE TABLE normal_policy(singleton INTEGER PRIMARY KEY CHECK(singleton=1),source BLOB NOT NULL,destination BLOB NOT NULL,commitment BLOB NOT NULL,max_rows INTEGER NOT NULL CHECK(max_rows>0),max_bytes INTEGER NOT NULL CHECK(max_bytes>0))")?;
        tx.execute("INSERT INTO normal_policy VALUES(1,?,?,?,?,?)",params![&source[..],&destination[..],&policy.commitment[..],max_rows,max_bytes])?;
        tx.commit()?;Ok(Self{db,policy,max_rows,max_bytes})
    }
    pub fn open(path:impl AsRef<std::path::Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64)->Result<Self>{
        if !Self::policy_valid(source,destination,max_rows,max_bytes){return Err(rusqlite::Error::InvalidQuery)}
        let mut db=Self::connect(path.as_ref())?;
        let policy=ReceiptPolicy::new(source,destination,secret);
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let valid:bool=tx.query_row("SELECT (SELECT count(*) FROM normal_policy)=1 AND EXISTS(SELECT 1 FROM normal_policy WHERE singleton=1 AND source=?1 AND destination=?2 AND commitment=?3 AND max_rows=?4 AND max_bytes=?5) AND (SELECT count(*) FROM normal_clock)=1 AND EXISTS(SELECT 1 FROM normal_clock WHERE singleton=1 AND typeof(tick)='integer' AND tick>=0)",params![&source[..],&destination[..],&policy.commitment[..],max_rows,max_bytes],|r|r.get(0))?;
        let (rows,bytes):(i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+96),0) FROM normal_effect",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let invalid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM normal_effect WHERE typeof(id)!='text' OR typeof(digest)!='blob' OR length(digest)!=32 OR typeof(epoch)!='integer' OR epoch<=0 OR typeof(binding)!='blob' OR length(binding)!=56 OR typeof(committed)!='integer' OR committed NOT IN (0,1))",[],|r|r.get(0))?;
        if !valid||invalid||rows>max_rows||bytes>max_bytes{return Err(rusqlite::Error::InvalidQuery)}
        tx.commit()?;Ok(Self{db,policy,max_rows,max_bytes})
    }
    /// Installing a fence never clears a previously committed effect.
    pub fn install_fence(&mut self,g:&NormalGrant,now:i64,secret:&[u8;32])->Result<bool>{
        self.apply(g,now,secret,false)
    }
    /// Return only after the durable reference effect commits. New epochs
    /// may recover a receipt for the same payload without duplicating it.
    pub fn accept(&mut self,g:&NormalGrant,now:i64,secret:&[u8;32])->Result<Option<NormalReceipt>>{
        if !self.apply(g,now,secret,true)?{return Ok(None)}
        Ok(Some(NormalReceipt(g.mac(RECEIPT,secret).finalize().into_bytes().into())))
    }
    fn apply(&mut self,g:&NormalGrant,now:i64,secret:&[u8;32],commit:bool)->Result<bool>{
        if now<0||!g.authorized(&self.policy,secret){return Ok(false)}
        let digest:[u8;32]=Sha256::digest(&g.payload).into();
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute(DEST_ADVANCE,[now])?!=1{return Ok(false)}
        // Keep authenticated observations even for expired grants.
        if now>=g.deadline{tx.commit()?;return Ok(false)}
        let ok=tx.execute(DEST_APPLY,params![&g.key,&digest[..],g.epoch,&g.binding[..],commit,self.max_rows,self.max_bytes])?==1;
        tx.commit()?;Ok(ok)
    }
}
