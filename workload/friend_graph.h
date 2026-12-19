#pragma once

#include "core/util/finite_zipf.h"
#include "workload/id_reuse.h"
#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

namespace affinity {

// MP-Router's static city graph. IDs are zero based here, independent of page placement.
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

    void Build(int size, double ratio, uint32_t seed) {
        ratio_ = ratio;
        friends_.assign(size, {});
        std::mt19937 rng(seed);
        // Use the same MT bits on libc++ and libstdc++ for reproducible graph IDs.
        auto index = [&rng](int count) { return int((uint64_t(rng()) * count) >> 32); };
        const int cities = std::min(11, size);
        const int span = size / cities;
        for (int city = 0; city < cities; ++city) {
            const int first = city * span;
            const int end = city + 1 == cities ? size : first + span;
            const int target = std::min(kTargetFriends, end - first - 1);
            for (int u = first; u < end; ++u) {
                auto& edges = friends_[u];
                while (int(edges.size()) < target) {
                    const int v = first + index(end - first);
                    if (u == v || std::any_of(edges.begin(), edges.end(),
                            [v](const Edge& e) { return e.id == v; })) continue;
                    edges.push_back({v, 0});
                    friends_[v].push_back({u, 0});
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
// A zero-affinity control still draws from the global logical ID space.
inline bool workload = false;
inline double anchor_reuse_prob = 0;
inline size_t anchor_reuse_window_size = 64;

// Keep only first IDs. A fresh Zipf draw can also fall inside the window.
struct AnchorHistory {
    IdReuseWindow window{0};
    uint64_t draws = 0, reused = 0, seen = 0;
    void ResetCounts() { draws = reused = seen = 0; }
};
inline thread_local AnchorHistory anchors;

inline int ReuseAnchor(int fresh) {
    if (anchor_reuse_prob == 0) return fresh;
    itemkey_t id = fresh;
    ++anchors.draws;
    anchors.reused += anchors.window.SelectAny(anchor_reuse_prob, id);
    anchors.seen += anchors.window.Remember(id, anchor_reuse_window_size);
    return static_cast<int>(id);
}
inline FriendGraph graph;
inline FiniteZipf ranks;
inline const FiniteZipf* FiniteRanks() { return ranks.enabled() ? &ranks : nullptr; }
// Only used by the separate YCSB fixed-writer experiment.
inline std::vector<uint8_t> owner;

template<class Draw>
int PickId(int anchor, int size, int hot_count, int hot_percent, Draw draw) {
    if (anchor >= 0) {
        const int id = graph.Pick(anchor, draw, [](int) { return true; });
        if (id >= 0) return id;
    }
    if (ranks.enabled()) return ranks.Offset(size, draw());
    const int hot = std::clamp(hot_count, 1, size);
    if (hot == size || draw() * 100 < hot_percent) return int(draw() * hot);
    return hot + int(draw() * (size - hot));
}
}  // namespace affinity
