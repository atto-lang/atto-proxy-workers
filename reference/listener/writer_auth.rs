//! Authenticated retirement and offline schema upgrade. Trusted local storage.
use hmac::{Hmac,Mac};
use sha2::Sha256;
use rusqlite::{params,Result,Transaction};
const AUTH_SCHEMA:&str="CREATE TABLE writer_auth(id INTEGER PRIMARY KEY CHECK(id=1),identity BLOB NOT NULL CHECK(typeof(identity)='blob' AND length(identity)=32),commitment BLOB NOT NULL CHECK(typeof(commitment)='blob' AND length(commitment)=32));";
const FLOOR_SCHEMA:&str="CREATE TABLE writer_retirement(id INTEGER PRIMARY KEY CHECK(id=1),floor INTEGER NOT NULL CHECK(typeof(floor)='integer' AND floor>=0)); INSERT INTO writer_retirement VALUES(1,0);";
const RENAME:&str="ALTER TABLE writer_policy RENAME TO writer_policy_v2;";
const ROSTER:&str="SELECT count(*),coalesce(sum(type='table' AND name IN ('writer_pending','writer_effect')),0),coalesce(sum(type='table' AND name='writer_policy'),0),coalesce(sum(type='table' AND name='writer_policy_v2'),0),coalesce(sum(type='table' AND name='writer_retirement'),0),coalesce(sum(type='table' AND name='writer_auth'),0) FROM sqlite_master";
const AUTH_READ:&str="SELECT identity,commitment FROM writer_auth WHERE id=1 AND typeof(identity)='blob' AND length(identity)=32 AND typeof(commitment)='blob' AND length(commitment)=32 AND (SELECT count(*) FROM writer_auth)=1";
const AUTH_INSERT:&str="INSERT INTO writer_auth VALUES(1,?,?)";
fn mac(key:&[u8;32],domain:&[u8],identity:&[u8;32])->Hmac<Sha256>{
    let mut m=Hmac::<Sha256>::new_from_slice(key).expect("fixed key");m.update(domain);m.update(identity);m
}
fn commitment(key:&[u8;32],identity:&[u8;32])->Hmac<Sha256>{mac(key,b"atto.listener.writer.key.v1\0",identity)}
fn ack(key:&[u8;32],identity:&[u8;32],expected:i64,through:i64)->Hmac<Sha256>{
    let mut m=mac(key,b"atto.listener.writer.retire.v1\0",identity);m.update(&expected.to_be_bytes());m.update(&through.to_be_bytes());m
}
/// Trusted acknowledgement issuer. The caller must independently authorize deletion.
pub fn sign_writer_retirement_ack(key:&[u8;32],identity:&[u8;32],expected:i64,through:i64)->Option<[u8;32]>{
    if *identity==[0;32]||expected<0||through<expected{return None;}
    Some(ack(key,identity,expected,through).finalize().into_bytes().into())
}
fn roster(tx:&Transaction<'_>)->Result<(i64,i64,i64,i64,i64,i64)>{
    tx.query_row(ROSTER,[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))
}
pub(crate) fn validate(tx:&Transaction<'_>)->Result<(Vec<u8>,Vec<u8>)>{
    if roster(tx)?!=(5,2,0,1,1,1){return Err(rusqlite::Error::InvalidQuery);}
    let row:(Vec<u8>,Vec<u8>)=tx.query_row(AUTH_READ,[],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if row.0.as_slice()==&[0u8;32][..]{return Err(rusqlite::Error::InvalidQuery);}
    Ok(row)
}
pub(crate) fn install(tx:&Transaction<'_>,identity:&[u8;32],key:&[u8;32])->Result<()>{
    if *identity==[0;32]{return Err(rusqlite::Error::InvalidQuery);}
    tx.execute_batch(AUTH_SCHEMA)?;
    let c=commitment(key,identity).finalize().into_bytes();tx.execute(AUTH_INSERT,params![&identity[..],&c[..]])?;Ok(())
}
pub(crate) fn verify(tx:&Transaction<'_>,identity:&[u8;32],key:&[u8;32],expected:i64,through:i64,tag:&[u8;32])->Result<bool>{
    let (i,c)=validate(tx)?;
    Ok(expected>=0&&through>=expected&&i.as_slice()==&identity[..]&&commitment(key,identity).verify_slice(&c).is_ok()&&ack(key,identity,expected,through).verify_slice(tag).is_ok())
}
/// Called in the same immediate transaction as full queue-state validation.
/// Old handles must be stopped before adoption. Existing retired floor is preserved.
pub(crate) fn migrate(tx:&Transaction<'_>,identity:&[u8;32],key:&[u8;32])->Result<()>{
    match roster(tx)?{
        (3,2,1,0,0,0)=>{tx.execute_batch(FLOOR_SCHEMA)?;}
        (4,2,1,0,1,0)=>{},
        (5,2,0,1,1,1)=>{
            let (i,c)=validate(tx)?;
            if i.as_slice()!=&identity[..]||commitment(key,identity).verify_slice(&c).is_err(){return Err(rusqlite::Error::InvalidQuery);}
            return Ok(());
        }
        _=>return Err(rusqlite::Error::InvalidQuery),
    }
    tx.execute_batch(RENAME)?;install(tx,identity,key)
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn transcript_vector(){
        let tag=sign_writer_retirement_ack(&[7;32],&[83;32],1,2).unwrap();
        let hex=tag.iter().map(|x|format!("{x:02x}")).collect::<Vec<_>>().join("");
        assert_eq!(hex,"36006ed7ca808b0376d7e3a1fb9ff9af240c5596857f8cc63247600bab3760a2");
    }
}
