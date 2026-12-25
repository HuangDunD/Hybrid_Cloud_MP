#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>
#include "hybrid/workload_index.h"

namespace hybrid {

// Each group starts with its seed, then the most frequently co-accessed
// candidates. Ties use (table, page), independently of the seed ranking.
inline std::vector<std::vector<WorkloadIndex::PageKey>> BuildSearchGroups(
        const WorkloadIndex& baseline,
        const std::vector<std::pair<double, WorkloadIndex::PageKey>>& seeds,
        size_t group_size) {
    using Page = WorkloadIndex::PageKey;
    using Slot = std::uint16_t;
    if (seeds.size() > std::numeric_limits<Slot>::max())
        throw std::length_error("too many slots for Hybrid co-access groups");

    std::vector<std::vector<Page>> groups;
    groups.reserve(seeds.size());
    for (const auto& seed : seeds) groups.push_back({seed.second});
    if (seeds.size() < 2 || group_size == 1) return groups;

    auto page_hash = [](const Page& p) {
        return (std::uint64_t(std::uint32_t(p.first)) << 32) | std::uint32_t(p.second);
    };
    std::unordered_map<Page, Slot, decltype(page_hash)> slots(seeds.size(), page_hash);
    for (size_t i = 0; i < seeds.size(); ++i)
        slots.emplace(seeds[i].second, static_cast<Slot>(i));

    // WorkloadIndex stores unique pages in PageKey order, including the
    // actual prefix of an aborted transaction. Project onto candidates only.
    // Compression is confined to co-access counts, never to writer scoring.
    using Pattern = std::vector<Slot>;
    struct PatternHash {
        size_t operator()(const Pattern& pages) const noexcept {
            size_t h = pages.size();
            for (Slot page : pages) h = h * 16777619u ^ page;
            return h;
        }
    };
    using Counts = std::unordered_map<Pattern, size_t, PatternHash>;
    Counts counts;
    const auto& transactions = baseline.Transactions();
    std::vector<const Counts::value_type*> representative(transactions.size(), nullptr);
    Pattern pattern;
    for (size_t i = 0; i < transactions.size(); ++i) {
        pattern.clear();
        for (const auto& visit : transactions[i].pages) {
            auto slot = slots.find(visit.page);
            if (slot != slots.end()) pattern.push_back(slot->second);
        }
        if (pattern.size() < 2) continue;
        auto [it, first] = counts.try_emplace(pattern, 0);
        it->second += transactions[i].count;
        // The first transaction occurs in every member's posting list.
        // Pointers to unordered_map elements remain valid across rehashes.
        if (first) representative[i] = &*it;
    }

    // Reuse one sparse row of counters rather than an N-by-N matrix.
    std::vector<size_t> overlap(seeds.size());
    std::vector<Slot> touched;
    touched.reserve(seeds.size());
    for (size_t i = 0; i < seeds.size(); ++i) {
        for (size_t id : baseline.Pages().at(seeds[i].second).transactions) {
            const auto* entry = representative[id];
            if (!entry) continue;
            for (Slot other : entry->first) {
                if (other == i) continue;
                if (!overlap[other]) touched.push_back(other);
                overlap[other] += entry->second;
            }
        }
        const size_t n = group_size ? std::min(group_size - 1, touched.size()) : touched.size();
        std::partial_sort(touched.begin(), touched.begin() + n, touched.end(), [&](Slot a, Slot b) {
            if (overlap[a] != overlap[b]) return overlap[a] > overlap[b];
            return seeds[a].second < seeds[b].second;
        });
        auto& group = groups[i];
        group.reserve(1 + n);
        for (size_t j = 0; j < n; ++j) group.push_back(seeds[touched[j]].second);
        for (Slot slot : touched) overlap[slot] = 0;
        touched.clear();
    }
    return groups;
}

} // namespace hybrid
