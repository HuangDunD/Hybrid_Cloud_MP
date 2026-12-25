#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <vector>
#include "hybrid/optimizer.h"

namespace hybrid {
inline constexpr unsigned kDefaultCalibrationGroupPercent = 48;
// Reserve a fraction of calibration pages for complete co-write components.
// The remaining hot pages still expose mixed local/remote writer paths.
inline FixedRules GroupCalibrationPages(const WorkloadIndex& baseline,
                                       const FixedRules& candidates, size_t limit,
                                       unsigned group_percent = kDefaultCalibrationGroupPercent) {
    using Page = WorkloadIndex::PageKey;
    limit = std::min(limit, candidates.size());
    if (limit == candidates.size()) return candidates;
    const size_t budget = limit * group_percent / 100;
    if (budget < 2) return Optimizer(baseline).HotPages(candidates, limit);

    // Each transaction connects the changed pages for each target. A star
    // gives the same components as all pairs without building a dense graph.
    struct Node {
        int target;
        size_t parent;
        size_t size = 1;
        uint64_t remote_writes = 0;
    };
    std::map<Page, size_t> slots;
    std::vector<Node> nodes;
    nodes.reserve(candidates.size());
    for (const auto& [page, target] : candidates) {
        slots.emplace(page, nodes.size());
        nodes.push_back({target, nodes.size()});
    }
    auto root = [&](size_t i) {
        while (i != nodes[i].parent) {
            nodes[i].parent = nodes[nodes[i].parent].parent;
            i = nodes[i].parent;
        }
        return i;
    };
    for (const auto& txn : baseline.Transactions()) {
        std::map<int, size_t> first;
        for (const auto& visit : txn.pages) {
            if (!visit.writes && !visit.changed) continue;
            const auto slot = slots.find(visit.page);
            if (slot == slots.end()) continue;
            auto& node = nodes[slot->second];
            // Rank by observed demand including failed attempts. Only actual
            // writes in complete successful transactions connect two pages.
            if (txn.record.home() != node.target) node.remote_writes += txn.count * visit.writes;
            if (!txn.record.complete() || !txn.record.committed() || !visit.changed) continue;
            auto [it, inserted] = first.emplace(node.target, slot->second);
            if (inserted) continue;
            auto a = root(it->second), b = root(slot->second);
            if (a == b) continue;
            if (nodes[a].size < nodes[b].size) std::swap(a, b);
            nodes[b].parent = a;
            nodes[a].size += nodes[b].size;
        }
    }

    struct Group {
        int target;
        uint64_t remote_writes = 0;
        std::vector<Page> pages;
    };
    std::map<size_t, Group> groups;
    for (const auto& [page, slot] : slots) {
        const auto id = root(slot);
        if (nodes[id].size < 2 || nodes[id].size > budget) continue;
        auto& group = groups[id];
        group.target = nodes[id].target;
        group.remote_writes += nodes[slot].remote_writes;
        group.pages.push_back(page);
    }
    std::vector<const Group*> ranked;
    std::map<int, size_t> used;
    for (const auto& [id, group] : groups) {
        if (!group.remote_writes) continue;
        ranked.push_back(&group);
        used.emplace(group.target, 0);
    }
    if (ranked.empty()) return Optimizer(baseline).HotPages(candidates, limit);
    std::sort(ranked.begin(), ranked.end(), [](const Group* a, const Group* b) {
        const auto x = a->remote_writes * b->pages.size();
        const auto y = b->remote_writes * a->pages.size();
        return x != y ? x > y : a->pages.front() < b->pages.front();
    });

    // Give each target a fair share first, then allow unused space to
    // accommodate uneven component sizes. Never truncate a component.
    const size_t share = budget / used.size();
    FixedRules selected;
    for (bool redistribute : {false, true}) {
        for (const Group* g : ranked) {
            if (budget - selected.size() < 2) break;
            const auto n = g->pages.size();
            if (!redistribute && used[g->target] + n > share) continue;
            if (n > budget - selected.size() || selected.count(g->pages.front())) continue;
            for (const Page& page : g->pages) selected.emplace(page, g->target);
            used[g->target] += n;
        }
    }
    FixedRules remaining = candidates;
    for (const auto& [page, target] : selected) remaining.erase(page);
    auto hot = Optimizer(baseline).HotPages(remaining, limit - selected.size());
    selected.merge(hot);
    return selected;
}
} // namespace hybrid
