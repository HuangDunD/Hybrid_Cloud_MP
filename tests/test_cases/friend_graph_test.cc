#include "workload/friend_graph.h"
#include "util/zipfan.h"

#include <cassert>
#include <iostream>
#include <set>

int main() {
    // Zero is the old generator. The first eligible ID seeds an empty history.
    assert(affinity::ReuseAnchor(7) == 7 && !affinity::anchors.draws);
    affinity::anchor_reuse_window_size = 2;
    affinity::anchor_reuse_prob = 1;
    assert(affinity::ReuseAnchor(0) == 0);
    assert(affinity::ReuseAnchor(20) == 0);
    assert(affinity::anchors.reused == 1 && affinity::anchors.seen == 1);
    affinity::anchors.ResetCounts();
    assert(affinity::ReuseAnchor(33) == 0 && affinity::anchors.reused == 1);
    assert(affinity::anchors.draws == 1 && affinity::anchors.seen == 1);
    IdReuseWindow recent(42);
    assert(!recent.Remember(1, 2));
    assert(!recent.Remember(2, 2));
    assert(recent.Remember(1, 2));
    assert(!recent.Remember(3, 2));
    itemkey_t id = 0;
    for (int i = 0; i < 1000; ++i) {
        assert(recent.SelectAny(1, id));
        assert(id == 1 || id == 3);
    }
    for (double p : {.1, .5, .9}) {
        affinity::anchor_reuse_prob = p;
        affinity::anchors = affinity::AnchorHistory{IdReuseWindow(42)};
        for (int i = 0; i < 100000; ++i) affinity::ReuseAnchor(i);
        assert(std::abs(affinity::anchors.reused / 100000.0 - p) < .005);
        assert(affinity::anchors.reused == affinity::anchors.seen);
    }
    affinity::anchor_reuse_prob = 0;

    FiniteZipf ranks;
    for (double theta : {0.1, 0.6, 0.8, 0.9, 1.1}) {
        ranks.Configure(10000, theta);
        ZipFanGen zipf(3000, theta, 17, &ranks);
        auto copy = zipf;
        int first = 0;
        for (int i = 0; i < 100000; ++i) {
            auto rank = zipf.next();
            assert(rank < 3000 && rank == copy.next());
            if (rank == 0) ++first;
        }
        double normalizer = 0;
        for (int i = 1; i <= 3000; ++i) normalizer += std::pow(i, -theta);
        assert(std::abs(first / 100000.0 - 1.0 / normalizer) < 0.004);
    }

    affinity::FriendGraph graph, replica;
    int draws = 0;
    auto any = [](int) { return true; };
    assert(graph.Pick(0, [&] { ++draws; return 0.0; }, any) == -1);
    assert(draws == 0);

    constexpr int size = 1100;
    graph.Build(size, 1.0, 42);
    replica.Build(size, 1.0, 42);
    std::mt19937 rng(1);
    auto uniform = [&] { return rng() / 4294967296.0; };
    for (int u = 0; u < size; ++u) {
        const double p = uniform();
        const int v = graph.Pick(u, [p] { return p; }, any);
        assert(v == replica.Pick(u, [p] { return p; }, any));
        assert(v >= 0 && v != u && v / 100 == u / 100);
        assert(graph.Pick(v, uniform, [u](int id) { return id == u; }) == u);
        assert(graph.Pick(u, uniform, [](int) { return false; }) == -1);
    }

    // Every vertex reaches the same target. Later reciprocal edges may add more.
    for (int u = 0; u < size; ++u) {
        std::set<int> items;
        for (;;) {
            int item = graph.Pick(u, uniform, [&](int id) { return !items.count(id); });
            if (item < 0) break;
            assert(item != u && item / 100 == u / 100);
            const bool inserted = items.insert(item).second;
            assert(inserted);
        }
        assert(items.size() >= 10);
    }
    graph.Build(size, 0.8, 42);
    int hits = 0;
    for (int i = 0; i < 100000; ++i) {
        const int v = graph.Pick(i % size, uniform, any);
        if (v >= 0) ++hits;
    }
    assert(hits > 79000 && hits < 81000);
    std::cout << "Friend picks out of 100000: " << hits << '\n';

    // Even with affinity zero the entire logical domain is sampled. No owner list is needed.
    affinity::workload = true;
    assert(!affinity::graph.enabled() && affinity::owner.empty());
    assert(affinity::PickId(-1, size, 10, 50, [] { return 0.0; }) == 0);
    assert(affinity::PickId(0, size, 10, 50, [] { return 0.99999; }) == size - 1);
    affinity::ranks.Configure(size, .95);
    for (int i = 0; i < 10000; ++i) {
        const double u = uniform();
        const int expected = affinity::ranks.Offset(size, u);
        for (int anchor : {-1, 0, size - 1})
            assert(affinity::PickId(anchor, size, 10, 50, [u] { return u; }) == expected);
    }
    affinity::graph.Build(size, 1.0, 42);
    std::set<int> owners;
    for (int i = 0; i < 1000; ++i) {
        const int id = affinity::PickId(0, size, 10, 50, uniform);
        assert(id > 0 && id < 100);
        owners.insert(id % 3);
    }
    assert(owners.size() == 3);

    // Deliberately shuffled, unequal domains. Ranks must index the same keys
    // as in ordinary YCSB, and reuse must never override a partition choice.
    std::vector<itemkey_t> a{4, 2}, b{5, 1, 6}, c{3, 0};
    affinity::primary.keys = {&a, &b, &c};
    affinity::primary.owner = {2, 1, 0, 2, 0, 1, 1};
    for (int home = 0; home < 3; ++home) {
        affinity::home = home;
        for (double p : {0., .1, .5, .9, 1.}) {
            affinity::local_ratio = p;
            affinity::locality_seed = 1234;
            affinity::local_draws = affinity::partition_draws = 0;
            int counts[3]{};
            for (int i = 0; i < 100000; ++i) {
                const double u = uniform();
                int id = affinity::PickAnchor(7, 1, 50, [u] { return u; });
                int target = affinity::primary.owner[id];
                const auto& keys = *affinity::primary.keys[target];
                assert(keys[affinity::ranks.Offset(keys.size(), u)] == itemkey_t(id));
                ++counts[target];
            }
            for (int n = 0; n < 3; ++n) {
                double expected = n == home ? p : (1 - p) / 2;
                assert(std::abs(counts[n] / 100000. - expected) < .006);
                if (expected == 0) assert(counts[n] == 0);
            }
            assert(affinity::partition_draws == 100000 && affinity::local_draws == uint64_t(counts[home]));
        }
    }
    assert(affinity::ChooseAnchorNode(0, 1, 0, affinity::locality_seed) == 0);
    affinity::anchor_reuse_prob = 1;
    affinity::anchors = affinity::AnchorHistory{IdReuseWindow(42)};
    assert(affinity::ReuseAnchor(5, &affinity::primary, 1) == 5);
    assert(affinity::ReuseAnchor(4, &affinity::primary, 0) == 4);
    assert(affinity::ReuseAnchor(2, &affinity::primary, 0) == 4);
    affinity::home = 0;
    affinity::anchor_reuse_prob = 0;
    affinity::primary = {};
    std::vector<std::vector<itemkey_t>> keys(3);
    for (int i = 0; i < size; ++i) {
        int node = (i * 7 + i / 5) % 3;
        keys[node].push_back(i);
        affinity::primary.owner.push_back(node);
    }
    for (const auto& k : keys) affinity::primary.keys.push_back(&k);
    const auto& owner = affinity::primary.owner;
    affinity::graph.Build(size, 1, 42, owner);
    replica.Build(size, 1, 42, owner);
    for (int u = 0; u < size; ++u) {
        std::set<int> edges;
        for (;;) {
            int v = affinity::graph.Pick(u, uniform, [&](int key) { return !edges.count(key); });
            if (v < 0) break;
            assert(owner[v] == owner[u] && v != u && u / 100 == v / 100);
            assert(replica.Pick(v, uniform, [u](int key) { return key == u; }) == u);
            edges.insert(v);
        }
        assert(edges.size() >= 10);
    }

    // Force the anchor to a remote node. Friends stay there, while non-friends
    // choose relative to the issuing node, including when it differs from the anchor.
    int remote = int(keys[2][0]);
    for (double ratio : {0., .1, .9, 1.}) {
        affinity::graph.Build(size, ratio, 42, owner);
        for (double p : {0., .5, 1.}) {
            affinity::local_ratio = p;
            affinity::follow = {};
            auto& stats = affinity::follow;
            int counts[3]{};
            for (int i = 0; i < 100000; ++i) {
                auto prior = stats.friends;
                int v = affinity::PickId(remote, size, 10, 50, uniform);
                if (stats.friends > prior) assert(owner[v] == 2 && remote != v);
                else ++counts[owner[v]];
            }
            assert(!stats.cross_partition && stats.friends + stats.fallbacks == 100000);
            assert(std::abs(stats.friends / 100000. - ratio) < .006);
            assert(stats.local == uint64_t(counts[0]));
            if (stats.fallbacks) for (int n = 0; n < 3; ++n) {
                double expected = n == 0 ? p : (1 - p) / 2;
                assert(std::abs(double(counts[n]) / stats.fallbacks - expected) < .025);
                if (expected == 0) assert(!counts[n]);
            }
        }
    }
    // A singleton group has no friend. Draw a fresh key from Home.
    std::vector<int> singleton(size, 0);
    singleton[remote] = 2;
    affinity::graph.Build(size, 1, 42, singleton);
    assert(affinity::graph.Pick(remote, uniform, any) == -1);
    assert(owner[affinity::PickId(remote, size, 10, 50, uniform)] == 0);
    assert(affinity::partition_draws == 100000);
}
