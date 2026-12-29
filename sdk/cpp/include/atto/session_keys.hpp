#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <openssl/hmac.h>
#include <openssl/crypto.h>
namespace atto::proxy {
using Key32 = std::array<unsigned char,32>;
struct SessionKeysV1 { std::array<unsigned char,16> session; Key32 initiator_ack,responder_ack; };
inline std::optional<SessionKeysV1> derive_session_keys_v1(const Key32& exporter,const Key32& transcript) {
 auto zero=[](const auto& b){return std::all_of(b.begin(),b.end(),[](auto x){return x==0;});};
 if(zero(exporter)||zero(transcript))return std::nullopt;
 Key32 prk{}; unsigned int n=0;
 if(!HMAC(EVP_sha256(),transcript.data(),32,exporter.data(),32,prk.data(),&n)||n!=32){OPENSSL_cleanse(prk.data(),32);return std::nullopt;}
 auto expand=[&](std::string label,Key32& out){label.push_back(1);unsigned int len=0;return HMAC(EVP_sha256(),prk.data(),32,reinterpret_cast<const unsigned char*>(label.data()),label.size(),out.data(),&len)!=nullptr&&len==32;};
 SessionKeysV1 k{};Key32 sid{};
 bool ok=expand("ATTO-PROXY-V1/session-id",sid)&&expand("ATTO-PROXY-V1/ack/initiator",k.initiator_ack)&&expand("ATTO-PROXY-V1/ack/responder",k.responder_ack);
 OPENSSL_cleanse(prk.data(),32);std::copy_n(sid.begin(),16,k.session.begin());OPENSSL_cleanse(sid.data(),32);
 if(!ok||zero(k.session)||zero(k.initiator_ack)||zero(k.responder_ack)||k.initiator_ack==k.responder_ack){OPENSSL_cleanse(k.initiator_ack.data(),32);OPENSSL_cleanse(k.responder_ack.data(),32);return std::nullopt;}return k;
}
}
