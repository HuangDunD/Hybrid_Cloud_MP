#include "workload/ycsb/friend_chat.h"
#include <cassert>
#include <set>
#include <sstream>

static void StableChat() {
    using namespace ycsb_chat;
    // Four equiprobable ranks. Each pair must have a private and a shared rank.
    Plan stable(480,3,5,0,0.5,0.9,42,123,1000,{1,3},true);
    Plan old(480,3,5,0,0.5,0.9,42,123,1000,{1,3});
    Plan other_duration(480,3,5,0,0.5,0.9,42,123,1,{3,1},true);
    assert(stable.stable && !old.stable && stable.groups==old.groups);
    assert(stable.active==old.active && stable.fingerprint==old.fingerprint);
    for (int r=0; r<stable.ranks; r+=2)
        assert(stable.active[r]+stable.active[r+1]==4);
    std::vector<int> room(480);
    for (int g=0; g<12; ++g)
        for (auto k:stable.groups[g]) room[k]=g;
    for (int home=0; home<3; ++home) {
        Cursor a(stable,home,5), replay(other_duration,home,5), extra(stable,home,6);
        for (int j=0;j<201;++j) { a.Next(j,false); a.Finish(true); }
        int lane_diff=0;
        for (int step=0;step<2560;++step) {
            auto keys=a.Next(0,true);
            assert(keys==replay.Next(123456ULL*step,true));
            lane_diff+=room[keys.front()]!=room[extra.Next(step,true).front()];
            assert(std::set<uint64_t>(keys.begin(),keys.end()).size()==10);
            const int g=room[keys[0]], slot=(g%3+3-home)%3;
            assert(slot<stable.active[g/3]);
            assert(keys.front()==stable.Speaker(g,slot,home,0));
            for (int l=0;l<5;++l) assert(room[keys[l]]==g);
            for (int l=5;l<10;++l) {
                const int written=room[keys[l]];
                if (stable.active[written/3]==1) assert(written%3==home);
            }
            a.Finish(step%2);replay.Finish(true);extra.Finish(true);
        }
        assert(lane_diff>1280);
        std::ostringstream counts,samples;
        a.Write(counts,samples);
        std::istringstream in(counts.str());std::string header;
        std::getline(in,header);
        int node,lane,g,n,bundles,commits,bc,total=0;
        uint64_t graph;
        while (in>>node>>lane>>g>>n>>bundles>>commits>>bc>>graph) {
            assert(node==home && lane==5 && graph==stable.fingerprint);
            if (stable.active[g/3]==1) assert(g%3==home && n==640);
            else assert(n==(g%3==home ? 320 : 160));
            assert(10*bundles==9*n);
            total+=n;
        }
        assert(total==2560);
    }
    // Same relative mix in any four consecutive visits at 50/25/25.
    Plan p(120,3,5,.8,.5,1,17,23,250,{3},true);
    Cursor c(p,1,0);
    for (int j=0;j<37;++j) {
        int frequency[3]={};
        for (int k=0;k<4;++k) {
            auto keys=c.Next(j,true);
            auto it=std::find_if(p.groups.begin(),p.groups.end(),[&](const auto& group) {
                return std::equal(keys.begin()+5,keys.end(),group.begin());
            });
            assert(it!=p.groups.end());
            ++frequency[it-p.groups.begin()];
            c.Finish(true);
        }
        assert(frequency[0]==1 && frequency[1]==2 && frequency[2]==1);
    }
    for (int writes=1;writes<=9;++writes) {
        Plan single(120,3,writes,.8,0,0,123,1,1,{1},true);
        Cursor local(single,2,0);
        for (int j=0;j<200;++j) {
            auto keys=local.Next(j,true);
            assert(std::set<uint64_t>(keys.begin(),keys.end()).size()==10);
            const auto& members=single.groups[2];
            for (auto key:keys)assert(std::find(members.begin(),members.end(),key)!=members.end());
            local.Finish(false);
        }
    }
    bool rejected=false;
    try {Plan bad(120,3,5,0,.5,.9,5,31,100,{2},true);}
    catch(const std::invalid_argument&){rejected=true;}
    assert(rejected);
}

int main() {
    StableChat();
    using namespace ycsb_chat;
    Plan common(100000,3,5,0.8,0.5,1,42,123,1000,{1,3});
    Plan fallback(100000,3,5,0.8,0.5,0,42,123,1000,{3,1});
    assert(common.groups==fallback.groups && common.active==fallback.active);
    std::set<uint64_t> ids;
    for (auto& room:common.groups) ids.insert(room.begin(),room.end());
    assert(ids.size()==100000 && *ids.begin()==0 && *ids.rbegin()==99999);
    bool single=false, shared=false;
    for (int r=0; r<common.ranks; ++r) {
        single |= common.active[r]==1;
        auto epoch=common.Epoch(r,100);
        assert(common.Epoch(r,1100)==epoch+1);
        for (int g=3*r;g<3*r+3;++g) {
            std::set<int> homes;
            std::set<uint64_t> users;
            for (int s=0; s<common.active[r]; ++s)
                for (int home=0; home<3; ++home)
                    if (common.Room(r,s,home,epoch)==g) {
                        homes.insert(home);
                        users.insert(common.Speaker(g,s,home,epoch));
                    }
            assert(int(users.size())==common.active[r]);
            if (common.active[r]==1) assert(homes.size()==1);
            shared |= homes.size()==3;
        }
    }
    assert(single && shared);
    Cursor a(common,0,0),b(common,0,0),c(fallback,0,0);
    for(int i=0;i<13;++i){a.Next(i,false);a.Finish(true);}
    int different=0;
    for(int i=0;i<5000;++i) {
        auto x=a.Next(i,true), y=b.Next(i,true), z=c.Next(i,true);
        assert(x==y && x[0]==z[0]);
        assert(std::set<uint64_t>(x.begin(),x.end()).size()==10);
        assert(std::set<uint64_t>(z.begin(),z.end()).size()==10);
        if(x!=z) ++different;
        a.Finish(i%2);b.Finish(i%2);c.Finish(true);
    }
    assert(different>4900);
    std::ostringstream a1,a2,b1,b2;
    a.Write(a1,a2);b.Write(b1,b2);
    assert(a1.str()==b1.str() && a2.str()==b2.str());
    for (int w=1;w<10;++w) {
        Plan tiny(120,3,w,0,1,1,2,0,50,{10});
        for (int home=0; home<3; ++home) {
            Cursor worker(tiny,home,1);
            for(int i=0;i<30;++i) {
                auto keys=worker.Next(i*25,true);
                assert(std::set<uint64_t>(keys.begin(),keys.end()).size()==10);
                assert(std::equal(keys.begin()+10-w,keys.end(),tiny.groups[home].begin()));
                worker.Finish(true);
            }
        }
    }
    for(auto choices: {std::vector<int>{},{0},{1,1},{11}}) {
        bool rejected=false;
        try { Plan invalid(120,3,5,0,0.5,1,42,0,1000,choices); }
        catch(const std::invalid_argument&) {rejected=true;}
        assert(rejected);
    }
}
