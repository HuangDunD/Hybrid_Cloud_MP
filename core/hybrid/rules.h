#pragma once

#include <atomic>
#include <map>
#include <memory>
#include "hybrid/collection.pb.h"

namespace hybrid {
// A transaction retains this immutable key map until it finishes. No page state.
struct Rules {
    uint64_t version = 0;
    std::map<std::pair<int, uint64_t>, int> targets;
    int Executor(int table, uint64_t key, int home) const {
        const auto it = targets.find({table, key});
        return it == targets.end() ? home : it->second;
    }
};
class RuleStore {
    std::shared_ptr<const Rules> current_ = std::make_shared<Rules>();
public:
    std::shared_ptr<const Rules> Snapshot() const { return std::atomic_load(&current_); }
    void Install(const RuleSet& input) {
        auto next = std::make_shared<Rules>();
        next->version = input.version();
        for (const auto& key : input.keys()) next->targets[{key.table_id(), key.key()}] = key.target();
        std::atomic_store(&current_, std::shared_ptr<const Rules>(std::move(next)));
    }
};
} // namespace hybrid
