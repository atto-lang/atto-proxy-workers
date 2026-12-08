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
fn transcript(domain:&[u8],secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8])->Hmac<Sha256> {
    let mut mac=Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts fixed-size key");
    mac.update(domain);
    mac.update(source);mac.update(destination);
    mac.update(&(key.len() as u64).to_be_bytes());mac.update(key.as_bytes());
    mac.update(&epoch.to_be_bytes());mac.update(&fence.to_be_bytes());
    mac.update(&Sha256::digest(payload));
    mac
}
/// Destination-side adapter calls this only after durable acceptance. Public signing
/// helper does not provide durable destination storage or authorize caller access.
pub fn sign_destination_receipt(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8])->[u8;32] {
    transcript(b"atto.listener.dlq.receipt.v1\0",secret,source,destination,key,epoch,fence,payload).finalize().into_bytes().into()
}
pub(crate) fn verify_receipt(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8],tag:&[u8;32])->bool {
    transcript(b"atto.listener.dlq.receipt.v1\0",secret,source,destination,key,epoch,fence,payload).verify_slice(tag).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_receipt_vectors() {
        let secret=std::array::from_fn(|i|i as u8);
        let source=[83u8;32];let destination=[68u8;32];
        let all:Vec<u8>=(0..=255u8).collect();
        fn hex(bytes:&[u8])->String {bytes.iter().map(|b|format!("{b:02x}")).collect::<Vec<_>>().join("")}
        assert_eq!(hex(&sign_destination_receipt(&secret,&source,&destination,"plain",8,1,b"")), "65ebb3e39ec6539f1b9da774c14857d502f287eae98d5294e9d6755cfd9e7494");
        assert_eq!(hex(&sign_destination_receipt(&secret,&source,&destination,"é\0😀",8,2,&[0,255])), "bb58f3c54affe57ba3c8a988f3aa0493800156cea3ad4efa42de71c852a7f5fb");
        assert_eq!(hex(&sign_destination_receipt(&secret,&source,&destination,"q",8,i64::MAX,b"payload")), "69fc4021bc7b709ecc73f36395ffffa3c327105400f4ade171a58355e21df06f");
        assert_eq!(hex(&sign_destination_receipt(&secret,&source,&destination,"",1,1,b"x")), "1976a36b73dd4f18fecd20c3feae472bdef6a6b60055b529507aea0397cdbc52");
        assert_eq!(hex(&sign_destination_receipt(&secret,&source,&destination,"long",i64::MAX,i64::MAX,&all)), "0df826d3c78ff0e1f660e4d301b31e79ddac00c9388f58f8be89439ad307d767");
    }
}

pub(crate) fn sign_delivery(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8])->[u8;32] {
    transcript(b"atto.listener.dlq.delivery.v1\0",secret,source,destination,key,epoch,fence,payload).finalize().into_bytes().into()
}
pub(crate) fn verify_delivery(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,fence:i64,payload:&[u8],tag:&[u8;32])->bool {
    transcript(b"atto.listener.dlq.delivery.v1\0",secret,source,destination,key,epoch,fence,payload).verify_slice(tag).is_ok()
}
