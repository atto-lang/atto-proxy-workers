#pragma once
#include "session_keys.hpp"
#include <span>
namespace atto::proxy {
using SessionId = std::array<unsigned char,16>;
inline constexpr std::size_t ack_envelope_size = 81;
inline constexpr std::array<unsigned char,8> ack_domain{'A','T','T','O','A','C','K','1'};
enum class AckRole : unsigned char { initiator, responder };
struct AckBounds { unsigned char direction; std::uint64_t id, incarnation, completed, acknowledged; };
inline std::uint64_t ack_load64(const unsigned char* p) noexcept {
 std::uint64_t v=0; for(unsigned i=0;i<8;++i) v=(v<<8)|p[i]; return v;
}
// Stateless verification only. Trusted caller supplies live route and current bounds,
// owns the frame exclusively, and atomically applies returned offset to live state.
inline std::optional<std::uint64_t> verify_ack_v1(std::span<const unsigned char> frame,
 const SessionId& sid,const Key32& key,const AckBounds& b) noexcept {
 auto zero=[](const auto& x){return std::all_of(x.begin(),x.end(),[](auto v){return v==0;});};
 if(frame.size()!=ack_envelope_size||zero(sid)||zero(key)||b.direction>1||b.id==0||b.incarnation==0||b.acknowledged>b.completed)return std::nullopt;
 const auto* p=frame.data();
 if(CRYPTO_memcmp(p,ack_domain.data(),8)!=0||CRYPTO_memcmp(p+8,sid.data(),16)!=0||p[24]!=b.direction||ack_load64(p+25)!=b.id||ack_load64(p+33)!=b.incarnation)return std::nullopt;
 Key32 tag{};unsigned n=0;
 const bool valid=HMAC(EVP_sha256(),key.data(),32,p,49,tag.data(),&n)!=nullptr&&n==32&&CRYPTO_memcmp(tag.data(),p+49,32)==0;
 OPENSSL_cleanse(tag.data(),tag.size());
 if(!valid)return std::nullopt;
 const auto offset=ack_load64(p+41);
 if(offset<b.acknowledged||offset>b.completed)return std::nullopt;
 return offset;
}
// Role and exporter are trusted handshake inputs, never wire-selected.
inline std::optional<std::uint64_t> verify_role_ack_v1(std::span<const unsigned char> frame,
 const SessionKeysV1& keys,AckRole local,const AckBounds& b) noexcept {
 if(local!=AckRole::initiator&&local!=AckRole::responder)return std::nullopt;
 if(keys.initiator_ack==keys.responder_ack)return std::nullopt;
 return verify_ack_v1(frame,keys.session,local==AckRole::initiator?keys.responder_ack:keys.initiator_ack,b);
}
}
