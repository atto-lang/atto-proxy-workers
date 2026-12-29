#include "ack_envelope.hpp"
#include <cassert>
#include <cstdio>
#include <limits>
#include <vector>
using namespace atto::proxy;
using Frame=std::array<unsigned char,81>;
static void put64(unsigned char* p,std::uint64_t v){for(int i=7;i>=0;--i){p[i]=static_cast<unsigned char>(v);v>>=8;}}
static Frame make(const SessionId& s,const Key32& k,unsigned char d=0,std::uint64_t id=1,std::uint64_t inc=1,std::uint64_t off=3){
 Frame f{};std::copy_n("ATTOACK1",8,f.begin());std::copy(s.begin(),s.end(),f.begin()+8);f[24]=d;put64(f.data()+25,id);put64(f.data()+33,inc);put64(f.data()+41,off);unsigned n=0;assert(HMAC(EVP_sha256(),k.data(),32,f.data(),49,f.data()+49,&n)&&n==32);return f;
}
int main(){SessionId sid{1};Key32 key{2};const auto good=make(sid,key);std::string hex;for(auto v:good){char s[3];std::snprintf(s,sizeof s,"%02x",static_cast<unsigned>(v));hex+=s;}
 assert(hex=="4154544f41434b3101000000000000000000000000000000000000000000000001000000000000000100000000000000037d70ca4409b849b21ed9faebb80c31e96c127c393b21d7e44d46c11271573afa");
 const AckBounds b{0,1,1,3,0};auto check=[&](std::span<const unsigned char> f){return verify_ack_v1(f,sid,key,b);};
 for(int cycle=0;cycle<100;++cycle){assert(check(good)==3);for(unsigned i=0;i<good.size();++i)for(unsigned j=0;j<8;++j){auto m=good;m[i]^=static_cast<unsigned char>(1u<<j);assert(!check(m));}
 for(std::size_t n=0;n<good.size();++n){assert(!check(std::span(good).first(n)));}
 std::array<unsigned char,82> extra{};std::copy(good.begin(),good.end(),extra.begin());assert(!check(extra));
 for(auto f:{make(SessionId{9},key),make(sid,Key32{9}),make(sid,key,1),make(sid,key,0,2),make(sid,key,0,1,2),make(sid,key,0,1,1,4),make(sid,key,0,1,1,UINT64_MAX)})assert(!check(f));
 assert(!verify_ack_v1(good,sid,key,AckBounds{0,1,1,2,0}));assert(!verify_ack_v1(make(sid,key,0,1,1,2),sid,key,AckBounds{0,1,1,3,3}));assert(verify_ack_v1(good,sid,key,AckBounds{0,1,1,3,3})==3);
 assert(!verify_ack_v1(good,SessionId{},key,b)&&!verify_ack_v1(good,sid,Key32{},b));assert(!verify_ack_v1(good,sid,key,AckBounds{0,1,1,2,3}));
 const auto maxframe=make(sid,key,1,UINT64_MAX,UINT64_MAX,UINT64_MAX);assert(verify_ack_v1(maxframe,sid,key,AckBounds{1,UINT64_MAX,UINT64_MAX,UINT64_MAX,UINT64_MAX-1})==UINT64_MAX);
 for(auto local:{AckRole::initiator,AckRole::responder})for(unsigned char c:{2,3}){Key32 e{1},context{c};auto k=derive_session_keys_v1(e,context);assert(k);auto own=local==AckRole::initiator?k->initiator_ack:k->responder_ack;auto peer=local==AckRole::initiator?k->responder_ack:k->initiator_ack;context[0]^=1;auto old=derive_session_keys_v1(e,context);assert(old);auto op=local==AckRole::initiator?old->responder_ack:old->initiator_ack;assert(!verify_role_ack_v1(make(k->session,own),*k,local,b));assert(!verify_role_ack_v1(make(old->session,op),*k,local,b));assert(!verify_role_ack_v1(make(k->session,op),*k,local,b));assert(verify_role_ack_v1(make(k->session,peer),*k,local,b)==3);assert(!verify_role_ack_v1(make(k->session,peer),*k,static_cast<AckRole>(2),b));auto equal=*k;equal.initiator_ack=equal.responder_ack;assert(!verify_role_ack_v1(make(k->session,peer),equal,local,b));}}
 std::puts("64800 single-bit rejects; 8900 malformed/binding rejects; 400 role/context scenarios PASS; unsigned boundary and configuration controls PASS");}
