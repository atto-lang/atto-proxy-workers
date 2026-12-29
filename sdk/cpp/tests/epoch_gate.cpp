#include "atto/epoch_gate.hpp"
#include <array>
#include <barrier>
#include <cassert>
#include <iostream>
#include <limits>
#include <thread>
#include <type_traits>
using G=atto::PublicationGate;
static_assert(!std::is_copy_constructible_v<G::Permit>);
static_assert(!std::is_copy_assignable_v<G::Permit>);
int main(){
    for(int h=0;h<100000;++h){
        G g(1,2), other(1,2);
        auto foreign=*other.begin_transition(2);
        G::Transition ticket;
        std::array<std::optional<G::Permit>,2> slots;
        std::array<bool,2> held{};
        std::int64_t epoch=1,target=0;
        int live=0,code=h;
        for(int i=0;i<5;++i,code/=10){
            int a=code%10;
            if(a<4){
                int slot=a%2,writer=1+a/2;
                if(!held[slot]){
                    bool want=target==0&&writer==epoch&&live<2;
                    slots[slot]=g.try_acquire(writer);
                    assert(bool(slots[slot])==want);
                    if(want){held[slot]=true;++live;}
                }
            }else if(a<6){
                int slot=a-4;
                if(slots[slot]){
                    auto moved=std::move(*slots[slot]);
                    slots[slot]->close();
                    moved.close();moved.close();
                }
                if(held[slot]){held[slot]=false;--live;}
            }else if(a<8){
                int next=a-4;
                bool want=target==0&&next>epoch;
                auto got=g.begin_transition(next);
                assert(bool(got)==want);
                if(want){ticket=*got;target=next;}
            }else{
                bool want=a==8&&target!=0&&live==0;
                assert(g.is_drained(ticket)==(target!=0&&live==0));
                assert(g.activate(a==8?ticket:foreign,target)==want);
                if(want){epoch=target;target=0;}
            }
            assert((g.snapshot()==std::pair{epoch,live}));
        }
    }
    for(int i=0;i<128;++i){
        G g(1,1);
        std::barrier start(2);
        std::optional<G::Permit> p;
        std::optional<G::Transition> t;
        std::thread a([&]{start.arrive_and_wait();p=g.try_acquire(1);});
        std::thread b([&]{start.arrive_and_wait();t=g.begin_transition(2);});
        a.join();b.join();
        assert(t&&!g.try_acquire(1)&&!g.try_acquire(2));
        if(p){assert(!g.is_drained(*t)&&!g.activate(*t,2));p.reset();}
        assert(g.is_drained(*t)&&!g.activate(*t,1)&&!g.activate(*t,3));
        assert(g.activate(*t,2)&&!g.activate(*t,2)&&!g.try_acquire(1));
        {auto next=g.try_acquire(2);assert(next&&!g.try_acquire(2));}
        assert((g.snapshot()==std::pair{std::int64_t(2),0}));
    }
    G g(1,2);
    auto a=g.try_acquire(1),b=g.try_acquire(1);
    *a=std::move(*b);b.reset();assert(g.snapshot().second==1);
    a.reset();assert(g.snapshot().second==0);
    auto surviving=[](){G local(1,1);return local.try_acquire(1);}();
    surviving.reset();
    G end(std::numeric_limits<std::int64_t>::max(),1);
    assert(!end.begin_transition(std::numeric_limits<std::int64_t>::min()));
    assert(!end.begin_transition(std::numeric_limits<std::int64_t>::max()));
    assert(!end.activate(G::Transition{},1));
    std::cout<<"PASS histories=100000 transitions=500000 races=128 move_and_lifetime_controls\n";
}
