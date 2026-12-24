#pragma once

#include "core/util/finite_zipf.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <ostream>
#include <random>
#include <stdexcept>
#include <vector>

// Logical membership and the session schedule never consult physical page,
// partition or executor metadata. Each worker owns its random streams.
namespace ycsb_chat {
using Keys = std::array<uint64_t, 10>;
constexpr int kSlots = 10;

inline uint64_t Mix(uint64_t x) {
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}
inline double Unit(uint64_t x) { return (x >> 11) * 0x1.0p-53; }

struct Plan {
    const int nodes, writes;
    const uint32_t graph_seed, workload_seed, session_ms;
    const double local, affinity;
    const bool stable;
    int ranks;
    FiniteZipf zipf;
    std::vector<int> active;
    std::vector<std::vector<uint64_t>> groups;
    uint64_t fingerprint = 0;

    Plan(int count, int machines, int write_count, double theta, double locality, double probability,
         uint32_t graph, uint32_t workload, uint32_t duration, std::vector<int> choices,
         bool stable_mode = false)
        : nodes(machines), writes(write_count), graph_seed(graph), workload_seed(workload),
          session_ms(duration), local(locality), affinity(probability), stable(stable_mode) {
        if (count < 1 || nodes < 1 || writes < 1 || writes > 9 || !session_ms ||
            !(local >= 0 && local <= 1 && affinity >= 0 && affinity <= 1) || choices.empty())
            throw std::invalid_argument("invalid chat parameters");
        std::sort(choices.begin(), choices.end());
        if (choices.front()<1 || choices.back()>kSlots ||
            std::adjacent_find(choices.begin(), choices.end())!=choices.end())
            throw std::invalid_argument("chat requires distinct active counts from 1 to 10");
        if (stable)
            for (int n: choices)
                if (n!=1 && n!=nodes)
                    throw std::invalid_argument("stable chat needs one speaker or one per node");
        // Each popularity rank has one room per preferred node. A room has
        // ten recipient slots and ten potential speakers per issuing node.
        ranks = (count / nodes) / (kSlots * (int64_t(nodes) + 1));
        if (ranks < 1) throw std::invalid_argument("not enough records for one chat rank");
        zipf.Configure(ranks, theta);
        std::vector<uint64_t> keys(count);
        std::iota(keys.begin(), keys.end(), uint64_t{0});
        std::mt19937_64 graph_rng(graph_seed);
        std::shuffle(keys.begin(), keys.end(), graph_rng);
        groups.resize(ranks * nodes);
        for (size_t i=0; i<keys.size(); ++i) groups[i % groups.size()].push_back(keys[i]);
        // Stratify consecutive ranks so that both hot and cold rooms can
        // have either level of activity. Membership is unchanged across cases.
        for (int r=0; r<ranks; ++r) {
            if (r % choices.size() == 0) std::shuffle(choices.begin(), choices.end(), graph_rng);
            active.push_back(choices[r % choices.size()]);
        }
        for (auto k: keys) fingerprint = Mix(fingerprint ^ (k+1));
        for (auto n: active) fingerprint = Mix(fingerprint ^ n);
    }

    uint64_t Epoch(int rank, uint64_t ms) const {
        if (stable) return 0;
        // Stagger boundaries across rooms, with the same phase on all nodes.
        return (ms + Mix((uint64_t(graph_seed)<<32) | unsigned(rank)) % session_ms) / session_ms;
    }
    int Offset(uint64_t value) const {
        if (nodes == 1 || Unit(value) < local) return 0;
        return 1 + int(Mix(value) % (nodes-1));
    }
    int Room(int rank, int slot, int home, uint64_t epoch) const {
        // A stable slot is the offset of the group's preferred node from home.
        // Single-speaker ranks use slot zero exclusively.
        if (stable) return rank*nodes + (home+slot)%nodes;
        // Invert a rotation. For each slot there is exactly one eligible
        // room per worker node; no waiting or rejection on quiet nodes.
        const auto x = Mix((uint64_t(workload_seed)<<32) ^ uint64_t(rank*kSlots+slot) ^ Mix(epoch+1));
        return rank*nodes + (home + nodes - Offset(x)) % nodes;
    }
    int SpeakerIndex(int group, int slot, int home, uint64_t epoch) const {
        // A speaker always issues on the same node, including after a handoff.
        if (stable) epoch=0;
        int index = (slot + int(Mix(epoch ^ Mix(group+1))%kSlots)) % kSlots;
        return kSlots + home*kSlots + index;
    }
    uint64_t Speaker(int group, int slot, int home, uint64_t epoch) const {
        return groups[group][SpeakerIndex(group,slot,home,epoch)];
    }
    void WriteGroups(std::ostream& out) const {
        out << "group\tpreferred\tactive\tmembers\n";
        for (int g=0; g<int(groups.size()); ++g) {
            out << g << '\t' << g%nodes << '\t' << active[g/nodes] << '\t';
            for (size_t i=0; i<groups[g].size(); ++i) out << (i ? "," : "") << groups[g][i];
            out << '\n';
        }
    }
};

class Cursor {
    const Plan& plan_;
    int home_, lane_;
    std::mt19937_64 selection_, details_;
    struct Counts { uint64_t attempts=0, bundles=0, commits=0, bundle_commits=0; };
    std::vector<Counts> counts_;
    struct Example { uint64_t ms; int group, slot; bool bundle; Keys keys; };
    std::vector<Example> examples_;
    bool measuring_=false, bundle_=false;
    int current_=-1;
    Keys keys_{};

    // Each batch covers the whole Zipf CDF, in a different order per worker.
    // Move the point within each stratum by an irrational rotation between
    // batches so that even cold ranks smaller than one stratum get sampled.
    struct RankStream {
        std::array<uint8_t,128> strata{};
        size_t pos = strata.size();
        uint64_t phase = 0;
        double Draw(std::mt19937_64& rng) {
            if (pos == strata.size()) {
                std::iota(strata.begin(),strata.end(),uint8_t{0});
                std::shuffle(strata.begin(),strata.end(),rng);
                pos = 0;
                phase += 0x9e3779b97f4a7c15ULL;
            }
            return (strata[pos++] + double(phase>>32)*0x1.0p-32)/strata.size();
        }
    };
    RankStream primary_, fallback_;
    uint64_t stream_ = 0;
    // Independent sequences for the main room and unbundled write positions.
    std::vector<std::array<uint64_t,2>> rank_turns_, room_turns_;

    void Reset(bool measured) {
        const uint64_t stream = Mix((uint64_t(plan_.workload_seed)<<32) | unsigned(home_))
                                ^ Mix(0xd00dcafe00000000ULL | (uint64_t(lane_)*2+measured));
        selection_.seed(Mix(stream ^ 0xf067a99bULL));
        details_.seed(Mix(stream ^ 0x574df729ULL));
        if (plan_.stable) {
            stream_=stream;
            rank_turns_.assign(plan_.ranks,{});
            room_turns_.assign(plan_.groups.size(),{});
            primary_=RankStream{};
            fallback_=RankStream{};
            primary_.phase=Mix(stream ^ 0x51abULL);
            fallback_.phase=Mix(stream ^ 0xfabbULL);
        }
    }
    // A threshold crossing allocates either floor(p*n) or ceil(p*n) of n
    // consecutive requests. Worker-specific phases avoid synchronized bursts.
    static uint64_t Quota(uint64_t n, double p, uint64_t phase) {
        return uint64_t(n*p+Unit(phase));
    }
    int StableSlot(int rank, bool fallback) {
        if (plan_.active[rank]==1) return 0;
        auto phase=Mix(stream_ ^ (uint64_t(rank)*2+fallback));
        auto n=rank_turns_[rank][fallback]++;
        auto prior=Quota(n,plan_.local,phase);
        if (Quota(n+1,plan_.local,phase)>prior) return 0;
        int remote=plan_.nodes-1;
        return 1+int((n-prior+Mix(phase)%remote)%remote);
    }
    uint64_t Other(int group, int pos, int skip) {
        const auto& members = plan_.groups[group];
        int n = int(members.size())-skip;
        int index = plan_.stable
            ? int((room_turns_[group][1]++ + Mix(stream_ ^ 0xfabc0000ULL ^ group))%n)
            : int(details_()%n);
        // At least ten eligible members and at most nine existing keys.
        while (std::find(keys_.begin(),keys_.begin()+pos,members[skip+index])!=keys_.begin()+pos)
            index=(index+1)%n;
        return members[skip+index];
    }
    void StableReads(int g, int slot, int reads) {
        const auto& members=plan_.groups[g];
        const uint64_t n=room_turns_[g][0]++;
        const auto phase=Mix(stream_ ^ 0x673b0000ULL ^ g);
        bundle_=Quota(n+1,plan_.affinity,phase)>Quota(n,plan_.affinity,phase);
        // Keep one speaker per issuing node. Rotate peers through all other
        // non-recipient keys, so short windows see the same read distribution.
        const int speaker=plan_.SpeakerIndex(g,slot,home_,0);
        keys_[0]=members[speaker];
        const int peers=int(members.size())-plan_.writes-1;
        int at=int((Mix(phase)+n*(reads-1))%peers);
        for (int i=1; i<reads; ++i) {
            const int index=plan_.writes+at;
            keys_[i]=members[index+(index>=speaker)];
            at=(at+1)%peers;
        }
    }
public:
    Cursor(const Plan& plan, int home, int lane)
        : plan_(plan), home_(home), lane_(lane), counts_(plan.groups.size()) {
        if (home<0 || home>=plan.nodes || lane<0) throw std::invalid_argument("invalid chat worker");
        Reset(false);
    }
    const Keys& Next(uint64_t elapsed_ms, bool measured) {
        if (measured && !measuring_) { Reset(true); measuring_=true; }
        int rank = int(plan_.zipf.Offset(plan_.ranks,plan_.stable ? primary_.Draw(selection_) : Unit(selection_())));
        int slot = plan_.stable ? StableSlot(rank,false) : int(selection_()%plan_.active[rank]);
        uint64_t epoch = plan_.Epoch(rank,elapsed_ms);
        int g = plan_.Room(rank,slot,home_,epoch);
        int reads=10-plan_.writes;
        if (plan_.stable) StableReads(g,slot,reads);
        else {
            bundle_ = Unit(selection_()) < plan_.affinity;
            keys_[0] = plan_.Speaker(g,slot,home_,epoch);
            for (int i=1; i<reads; ++i) keys_[i]=Other(g,i,plan_.writes);
        }
        for (int i=reads; i<10; ++i) {
            if (bundle_) keys_[i]=plan_.groups[g][i-reads];
            else {
                // A non-bundle write independently chooses a rank, logical
                // locality and member, regardless of the initial room.
                int r=int(plan_.zipf.Offset(plan_.ranks,plan_.stable ? fallback_.Draw(details_) : Unit(details_())));
                int other=plan_.stable ? plan_.Room(r,StableSlot(r,true),home_,0)
                                       : r*plan_.nodes + (home_+plan_.Offset(details_()))%plan_.nodes;
                keys_[i]=Other(other,i,0);
            }
        }
        if (measured) {
            current_=g;
            ++counts_[g].attempts;
            counts_[g].bundles+=bundle_;
            if (examples_.size()<32) examples_.push_back({elapsed_ms,g,slot,bundle_,keys_});
        }
        return keys_;
    }
    void Finish(bool committed) {
        if (current_>=0 && committed) {
            ++counts_[current_].commits;
            counts_[current_].bundle_commits+=bundle_;
        }
        current_=-1;
    }
    void Write(std::ostream& out, std::ostream& sample) const {
        out << "home\tlane\tgroup\tattempts\tbundles\tcommits\tbundle_commits\tgraph\n";
        for (int i=0; i<int(counts_.size()); ++i) {
            const auto& c=counts_[i];
            if (c.attempts) out << home_ << '\t' << lane_ << '\t' << i << '\t' << c.attempts << '\t'
                << c.bundles << '\t' << c.commits << '\t' << c.bundle_commits << '\t' << plan_.fingerprint << '\n';
        }
        sample << "home\tlane\tms\tgroup\tslot\tbundle\tkeys\n";
        for (auto& e: examples_) {
            sample << home_ << '\t' << lane_ << '\t' << e.ms << '\t' << e.group << '\t' << e.slot << '\t' << e.bundle << '\t';
            for (size_t i=0; i<e.keys.size(); ++i) sample << (i ? "," : "") << e.keys[i];
            sample << '\n';
        }
    }
};
}  // namespace ycsb_chat
