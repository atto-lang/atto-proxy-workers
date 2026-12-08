use hmac::{Hmac,Mac};
use sha2::{Digest,Sha256};

#[derive(PartialEq,Eq)]
pub(crate) struct ReceiptPolicy {
    pub source:[u8;32],pub destination:[u8;32],pub commitment:[u8;32],
}
impl ReceiptPolicy {
    pub fn new(source:[u8;32],destination:[u8;32],secret:&[u8;32])->Self {
        let mut hash=Sha256::new();
        hash.update(b"atto.listener.dlq.key.v1\0");
        hash.update(source);hash.update(destination);hash.update(secret);
        Self{source,destination,commitment:hash.finalize().into()}
    }
    pub fn matches_key(&self,secret:&[u8;32])->bool {
        self.commitment==Self::new(self.source,self.destination,secret).commitment
    }
}
fn transcript(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8])->Hmac<Sha256> {
    let mut mac=Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts fixed-size key");
    mac.update(b"atto.listener.dlq.receipt.v1\0");
    mac.update(source);mac.update(destination);
    mac.update(&(key.len() as u64).to_be_bytes());mac.update(key.as_bytes());
    mac.update(&epoch.to_be_bytes());mac.update(&fence.to_be_bytes());
    mac.update(&Sha256::digest(payload));
    mac
}
/// Destination-side adapter calls this only after durable acceptance. Public signing
/// helper does not provide durable destination storage or authorize caller access.
pub fn sign_destination_receipt(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8])->[u8;32] {
    transcript(secret,source,destination,key,epoch,fence,payload).finalize().into_bytes().into()
}
pub(crate) fn verify_receipt(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8],tag:&[u8;32])->bool {
    transcript(secret,source,destination,key,epoch,fence,payload).verify_slice(tag).is_ok()
}
