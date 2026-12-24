#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>
#include "hybrid/collection.pb.h"

namespace hybrid {
// A route key is the logical identity used by the execution path.  Rules are
// expanded from selected pages to all keys before they reach this class, so a
// lookup never needs to know the physical page.
struct RouteKey {
    int table = 0;
    uint64_t key = 0;

    bool operator==(const RouteKey& other) const noexcept {
        return table == other.table && key == other.key;
    }
};

struct RouteKeyHash {
    size_t operator()(const RouteKey& value) const noexcept {
        const auto table = std::hash<int>{}(value.table);
        const auto key = std::hash<uint64_t>{}(value.key);
        return table ^ (key + 0x9e3779b97f4a7c15ULL + (table << 6) + (table >> 2));
    }
};

// A transaction retains one immutable snapshot. No page state.  The route
// table is built off the execution path and is never mutated after publishing,
// so readers only need a shared snapshot and one hash lookup.
struct Rules {
    uint64_t version = 0;
    Rules() = default;
    explicit Rules(const RuleSet& input) : version(input.version()) {
        routes_.reserve(static_cast<size_t>(input.keys_size()));
        // Assignment preserves the old RuleSet semantics where the last
        // duplicate key wins.
        for (const auto& rule : input.keys())
            routes_[RouteKey{rule.table_id(), rule.key()}] = rule.target();
    }

    bool Empty() const { return routes_.empty(); }
    size_t Size() const { return routes_.size(); }

    int Executor(int table, uint64_t key, int home) const {
        const auto it = routes_.find(RouteKey{table, key});
        return it == routes_.end() ? home : it->second;
    }
private:
    std::unordered_map<RouteKey, int, RouteKeyHash> routes_;
};
class RuleStore {
    std::shared_ptr<const Rules> current_ = std::make_shared<Rules>();
public:
    std::shared_ptr<const Rules> Snapshot() const { return std::atomic_load(&current_); }
    void Install(const RuleSet& input) {
        std::atomic_store(&current_, std::make_shared<const Rules>(input));
    }
};
} // namespace hybrid
