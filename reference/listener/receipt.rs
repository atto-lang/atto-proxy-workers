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

/// Version 2 authenticates the entire lease tuple. These helpers do not
/// activate the protocol; source/destination migration must reject v1 first.
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub struct LeaseTokenV2 { incarnation:i64, fence:i64 }
impl LeaseTokenV2 {
    pub fn new(incarnation:i64,fence:i64)->Option<Self>{
        if incarnation<=0 || fence<=0 {None} else {Some(Self{incarnation,fence})}
    }
    pub fn incarnation(self)->i64 {self.incarnation}
    pub fn fence(self)->i64 {self.fence}
    /// Pure successor; caller must check expiry and commit atomically.
    pub fn successor(self)->Option<Self>{
        if let Some(f)=self.fence.checked_add(1) {Self::new(self.incarnation,f)}
        else {Self::new(self.incarnation.checked_add(1)?,1)}
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum ReceiptDomainV2 { Delivery, Receipt }
impl ReceiptDomainV2 {
    fn bytes(self)->&'static [u8] {
        match self {Self::Delivery=>b"atto.listener.dlq.delivery.v2\0",Self::Receipt=>b"atto.listener.dlq.receipt.v2\0"}
    }
}
fn transcript_v2(domain:ReceiptDomainV2,secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,token:LeaseTokenV2,payload:&[u8])->Option<Hmac<Sha256>> {
    if epoch<=0 || source==destination || *source==[0;32] || *destination==[0;32] {return None;}
    let length=u64::try_from(key.len()).ok()?;
    let mut mac=Hmac::<Sha256>::new_from_slice(secret).ok()?;
    mac.update(domain.bytes());mac.update(source);mac.update(destination);
    mac.update(&length.to_be_bytes());mac.update(key.as_bytes());
    mac.update(&epoch.to_be_bytes());mac.update(&token.incarnation.to_be_bytes());mac.update(&token.fence.to_be_bytes());
    mac.update(&Sha256::digest(payload));
    Some(mac)
}
pub fn sign_v2(domain:ReceiptDomainV2,secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,token:LeaseTokenV2,payload:&[u8])->Option<[u8;32]> {
    Some(transcript_v2(domain,secret,source,destination,key,epoch,token,payload)?.finalize().into_bytes().into())
}
pub fn verify_v2(domain:ReceiptDomainV2,secret:&[u8;32],source:&[u8;32],destination:&[u8;32],key:&str,epoch:i64,token:LeaseTokenV2,payload:&[u8],tag:&[u8;32])->bool {
    transcript_v2(domain,secret,source,destination,key,epoch,token,payload).is_some_and(|mac|mac.verify_slice(tag).is_ok())
}
#[cfg(test)]
mod v2_tests {
    use super::*;
    fn hex(bytes:&[u8])->String {bytes.iter().map(|b|format!("{b:02x}")).collect::<Vec<_>>().join("")}
    #[test]
    fn boundaries_and_independent_v2_vectors(){
        let secret=std::array::from_fn(|i|i as u8);let source=[83;32];let dest=[68;32];
        let a=LeaseTokenV2::new(1,1).unwrap();let b=LeaseTokenV2::new(2,1).unwrap();
        let max=LeaseTokenV2::new(i64::MAX,i64::MAX).unwrap();
        assert!(LeaseTokenV2::new(0,1).is_none());assert!(LeaseTokenV2::new(1,-1).is_none());
        assert_eq!(LeaseTokenV2::new(1,i64::MAX).unwrap().successor(),Some(b));
        assert!(max.successor().is_none());assert!(b>LeaseTokenV2::new(1,i64::MAX).unwrap());
        let tag=sign_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",8,a,b"x").unwrap();
        assert_eq!(hex(&tag),"3d520c3ec12f147f7a33da902d16a6ca62c9a9a9852b2171e9a6d261150954c0");
        assert_eq!(hex(&sign_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",8,b,b"x").unwrap()),"3a8c56e8183645faa21cc5afb564b84c53a7c4f08dffa5f3ce0f6195f27d12f3");
        assert_eq!(hex(&sign_v2(ReceiptDomainV2::Receipt,&secret,&source,&dest,"é\0😀",i64::MAX,max,&[0,255]).unwrap()),"79893385eab128e9fa873a5aa43f921f5fb6eb8dcb14b7375cdbcc50a51d43e3");
        assert!(verify_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",8,a,b"x",&tag));
        assert!(!verify_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",8,b,b"x",&tag));
        assert!(!verify_v2(ReceiptDomainV2::Receipt,&secret,&source,&dest,"q",8,a,b"x",&tag));
        let legacy=sign_delivery(&secret,&source,&dest,"q",8,1,b"x");
        assert!(!verify_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",8,a,b"x",&legacy));
        assert!(sign_v2(ReceiptDomainV2::Delivery,&secret,&source,&source,"q",8,a,b"x").is_none());
        assert!(sign_v2(ReceiptDomainV2::Delivery,&secret,&source,&dest,"q",0,a,b"x").is_none());
    }
}

fn retirement_mac(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64)->Hmac<Sha256>{
    let mut mac=Hmac::<Sha256>::new_from_slice(secret).expect("fixed key");
    mac.update(b"atto.listener.dlq.retire.v1\0");mac.update(source);mac.update(destination);mac.update(&through.to_be_bytes());mac
}
pub(crate) fn sign_retirement(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64)->[u8;32]{
    retirement_mac(secret,source,destination,through).finalize().into_bytes().into()
}
pub(crate) fn verify_retirement(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64,tag:&[u8;32])->bool{
    through>0&&retirement_mac(secret,source,destination,through).verify_slice(tag).is_ok()
}

#[cfg(test)]
mod retirement_vectors {
    use super::*;
    #[test]
    fn independent_grant_vectors(){
        let secret=std::array::from_fn(|i|i as u8);
        let src=[83u8;32];let dst=[68u8;32];
        let vectors=[(1,"eff03403d46f0473f8965085e65301e01e8405c7dd57c6f1e50a33af2a49569e"),(2,"007fdebcd04a33e2093f6b6ef4b4761d44981c8b84480c52d42dd63527e4aa13"),(i64::MAX,"003e8623a96121219b53f09c82b9262abac066719b8adcb6d92eccb2c6cde272")];
        for (floor,want) in vectors {
            let tag=sign_retirement(&secret,&src,&dst,floor);
            let hex=tag.iter().map(|b|format!("{b:02x}")).collect::<Vec<_>>().join("");
            assert_eq!(hex,want);
            assert!(verify_retirement(&secret,&src,&dst,floor,&tag));
            assert!(!verify_retirement(&secret,&[88;32],&dst,floor,&tag));
            assert!(!verify_retirement(&secret,&src,&[88;32],floor,&tag));
            assert!(!verify_retirement(&secret,&src,&dst,floor-1,&tag));
        }
    }
}

fn retirement_ack_mac(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64)->Hmac<Sha256>{
    let mut mac=Hmac::<Sha256>::new_from_slice(secret).expect("fixed key");
    mac.update(b"atto.listener.dlq.retire.ack.v1\0");mac.update(source);mac.update(destination);mac.update(&through.to_be_bytes());mac
}
pub(crate) fn sign_retirement_ack(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64)->[u8;32]{
    retirement_ack_mac(secret,source,destination,through).finalize().into_bytes().into()
}
pub(crate) fn verify_retirement_ack(secret:&[u8;32],source:&[u8;32],destination:&[u8;32],through:i64,tag:&[u8;32])->bool{
    through>0&&retirement_ack_mac(secret,source,destination,through).verify_slice(tag).is_ok()
}

#[cfg(test)]
mod retirement_ack_vectors {
    use super::*;
    #[test]
    fn independent_ack_vectors(){
        let secret=std::array::from_fn(|i|i as u8);
        let src=[83u8;32];let dst=[68u8;32];
        for (floor,want) in [(1,"02960f2b15aa48aea52c40452c7760f276dc4a53e66eaa4cf53ca790e496a2a3"),(2,"a52eb70b84d39d2599a524660a32e5d6876a4e0410401bf26e2c8fbdf4a335aa"),(i64::MAX,"5e582607f09d3fb7067dc95d47a27a18e769416356d2931e0f38b121a60db3ec")]{
            let tag=sign_retirement_ack(&secret,&src,&dst,floor);
            assert_eq!(tag.iter().map(|b|format!("{b:02x}")).collect::<Vec<_>>().join(""),want);
            assert!(verify_retirement_ack(&secret,&src,&dst,floor,&tag));
            assert!(!verify_retirement_ack(&secret,&dst,&src,floor,&tag));
            assert!(!verify_retirement_ack(&secret,&src,&dst,floor-1,&tag));
            assert!(!verify_retirement(&secret,&src,&dst,floor,&tag));
        }
    }
}
