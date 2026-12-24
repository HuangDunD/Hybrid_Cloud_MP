#pragma once

#include "core/util/finite_zipf.h"
#include "workload/id_reuse.h"
#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

namespace affinity {

// MP-Router's static city graph. Graph IDs are zero based, including TPC-C items.
class FriendGraph {
    struct Edge {
        int id;
        float weight;
    };
    std::vector<std::vector<Edge>> friends_;
    double ratio_ = 0;

public:
    // Fixed midpoint of MP-Router's 5..15 range. Incoming edges may raise the degree.
    static constexpr int kTargetFriends = 10;

    void Build(int size, double ratio, uint32_t seed, const std::vector<int>& owner = {}) {
        ratio_ = ratio;
        friends_.assign(size, {});
        std::mt19937 rng(seed);
        // Use the same MT bits on libc++ and libstdc++ for reproducible graph IDs.
        auto index = [&rng](int count) { return int((uint64_t(rng()) * count) >> 32); };
        const int cities = std::min(11, size);
        const int span = size / cities;
        const int nodes = owner.empty() ? 1 : 1 + *std::max_element(owner.begin(), owner.end());
        std::vector<std::vector<int>> members(nodes);
        for (int city = 0; city < cities; ++city) {
            const int first = city * span;
            const int end = city + 1 == cities ? size : first + span;
            // Build independent same-city groups per logical owner. Never use
            // the initiating node, the current page holder or Hybrid's rules.
            for (auto& ids : members) ids.clear();
            for (int id = first; id < end; ++id)
                members[owner.empty() ? 0 : owner[id]].push_back(id);
            for (const auto& ids : members) {
                const int target = std::min(kTargetFriends, int(ids.size()) - 1);
                for (int u : ids) {
                    auto& edges = friends_[u];
                    while (int(edges.size()) < target) {
                        const int v = ids[index(ids.size())];
                        if (u == v || std::any_of(edges.begin(), edges.end(),
                                [v](const Edge& e) { return e.id == v; })) continue;
                        edges.push_back({v, 0});
                        friends_[v].push_back({u, 0});
                    }
                }
            }
        }
        // The relation is symmetric, but u's preference for v is independent of v's for u.
        for (auto& edges : friends_) {
            std::sort(edges.begin(), edges.end(), [](const Edge& a, const Edge& b) { return a.id < b.id; });
            for (auto& edge : edges) edge.weight = 0.001f + 0.999f * (rng() / 4294967296.0f);
        }
    }

    bool enabled() const { return ratio_ > 0; }

    // Sample proportionally among eligible friends. -1 means use the original generator.
    template<class Draw, class Eligible>
    int Pick(int anchor, Draw draw, Eligible eligible) const {
        if (!enabled() || draw() >= ratio_) return -1;
        const auto& edges = friends_[anchor];
        double total = 0;
        for (const auto& e : edges)
            if (eligible(e.id)) total += e.weight;
        double p = draw() * total;
        for (const auto& e : edges)
            if (eligible(e.id) && (p -= e.weight) < 0) return e.id;
        return -1;
    }
};

// Initialized once before starting workers, shared read-only throughout all three phases.
inline bool workload = false;
// Zero preserves the original worker streams. The graph's seed is separate.
inline uint32_t workload_seed = 0;
// Every non-edge draw independently chooses a partition. A missing ratio keeps
// historical global sampling. An explicit zero excludes Home on multiple nodes.
inline double local_ratio = -1;
inline int home = 0;
inline thread_local uint64_t locality_seed = 0;
inline thread_local uint64_t partition_draws = 0, local_draws = 0;

struct FollowStats {
    uint64_t fallbacks = 0, local = 0, friends = 0, cross_partition = 0;
};
inline thread_local FollowStats follow;

inline int ChooseAnchorNode(int origin, int count, double probability, uint64_t& seed) {
    if (count == 1 || FastRand(&seed) / 4294967296.0 < probability) return origin;
    // Map [0, count-2] to all nodes except origin.
    const int other = (uint64_t(FastRand(&seed)) * (count - 1)) >> 32;
    return other + (other >= origin);
}

// Borrow the same immutable rank -> key lists used by the regular workload.
// The graph and the optional reuse window share the reverse lookup.
struct AnchorPartitions {
    std::vector<const std::vector<itemkey_t>*> keys;
    std::vector<int> owner;
    int Choose(bool anchor = true) const {
        int target = ChooseAnchorNode(home, int(keys.size()), local_ratio, locality_seed);
        if (anchor) {
            ++partition_draws;
            local_draws += target == home;
        } else {
            ++follow.fallbacks;
            follow.local += target == home;
        }
        return target;
    }
};
inline AnchorPartitions primary, checking, items;

inline double anchor_reuse_prob = 0;
inline size_t anchor_reuse_window_size = 64;

// Keep only first IDs. A fresh Zipf draw can also fall inside the window.
struct AnchorHistory {
    IdReuseWindow window{0};
    uint64_t draws = 0, reused = 0, seen = 0;
    void ResetCounts() { draws = reused = seen = 0; }
};
inline thread_local AnchorHistory anchors;

inline int ReuseAnchor(int fresh, const AnchorPartitions* partitions = nullptr, int target = -1) {
    if (anchor_reuse_prob == 0) return fresh;
    itemkey_t id = fresh;
    ++anchors.draws;
    anchors.reused += partitions
        ? anchors.window.Select(anchor_reuse_prob, [&](itemkey_t key) {
              return partitions->owner[key] == target;
          }, id)
        : anchors.window.SelectAny(anchor_reuse_prob, id);
    anchors.seen += anchors.window.Remember(id, anchor_reuse_window_size);
    return static_cast<int>(id);
}
inline FriendGraph graph;
// The caller supplies graph IDs (zero based), even for one-based item keys.
template<class Draw, class Eligible>
int PickFriend(int anchor, Draw draw, Eligible eligible, const AnchorPartitions& partitions) {
    const int id = graph.Pick(anchor, draw, eligible);
    if (id >= 0 && local_ratio >= 0) {
        ++follow.friends;
        follow.cross_partition += partitions.owner[anchor] != partitions.owner[id];
    }
    return id;
}
inline FiniteZipf ranks;
inline const FiniteZipf* FiniteRanks() { return ranks.enabled() ? &ranks : nullptr; }
// Only used by the separate YCSB fixed-writer experiment.
inline std::vector<uint8_t> owner;

template<class Draw>
int PickRank(int size, int hot_count, int hot_percent, Draw draw) {
    if (ranks.enabled()) return ranks.Offset(size, draw());
    const int hot = std::clamp(hot_count, 1, size);
    if (hot == size || draw() * 100 < hot_percent) return int(draw() * hot);
    return hot + int(draw() * (size - hot));
}

// Only an anchor may use the reuse window. A failed edge draw chooses
// independently relative to Home, never relative to the anchor's owner.
template<class Draw>
int PickAnchor(int size, int hot_count, int hot_percent, Draw draw,
               const AnchorPartitions& partitions = primary) {
    if (local_ratio < 0)
        return ReuseAnchor(PickRank(size, hot_count, hot_percent, draw));
    const int target = partitions.Choose();
    const auto& keys = *partitions.keys[target];
    const int rank = PickRank(int(keys.size()), hot_count, hot_percent, draw);
    return ReuseAnchor(int(keys[rank]), &partitions, target);
}

template<class Draw>
int PickId(int anchor, int size, int hot_count, int hot_percent, Draw draw,
           const AnchorPartitions& partitions = primary, bool distinct = false) {
    if (anchor >= 0) {
        const int id = PickFriend(anchor, draw, [](int) { return true; }, partitions);
        if (id >= 0) return id;
    }
    const auto* keys = local_ratio < 0 ? nullptr : partitions.keys[partitions.Choose(false)];
    int id;
    do {
        int rank = PickRank(keys ? int(keys->size()) : size, hot_count, hot_percent, draw);
        id = keys ? int((*keys)[rank]) : rank;
    } while (distinct && id == anchor);
    return id;
}
}  // namespace affinity
