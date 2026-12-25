#pragma once

#include <algorithm>
#include <cstdint>
#include <unordered_map>
#include "hybrid/collection.pb.h"

namespace hybrid {
// IDs and clocks are properties of attempts, not of their observed access paths.
// Keep ordering, unresolved pages, and changed flags (a failed last write may
// only have been attempted). Never infer a suffix from another transaction.
inline bool SameTransactionKind(const Transaction& a, const Transaction& b) {
    return a.hybrid_collect_epoch_id() == b.hybrid_collect_epoch_id() &&
        a.rule_version() == b.rule_version() && a.system_mode() == b.system_mode() &&
        a.protocol() == b.protocol() && a.home() == b.home() &&
        a.complete() == b.complete() && a.committed() == b.committed() &&
        a.writers_size() == b.writers_size() &&
        std::equal(a.writers().begin(), a.writers().end(), b.writers().begin());
}

inline bool SameAccesses(const Transaction& a, const Transaction& b) {
    if (a.accesses_size() != b.accesses_size()) return false;
    for (int i = 0; i < a.accesses_size(); ++i) {
        const auto& x = a.accesses(i);
        const auto& y = b.accesses(i);
        if (x.table_id() != y.table_id() || x.key() != y.key() || x.page_id() != y.page_id() ||
            x.executor() != y.executor() || x.reads() != y.reads() || x.writes() != y.writes() ||
            x.changed() != y.changed()) return false;
    }
    return true;
}

// The hash selects a short list only. A collision always gets a full comparison.
class TransactionTemplates {
    std::unordered_multimap<uint64_t, size_t> slots_;
public:
    static uint64_t Hash(const Transaction& t) {
        uint64_t h = t.home();
        auto mix = [&](uint64_t n) { h = (h ^ n) * 1099511628211ULL; };
        mix(t.committed()); mix(t.rule_version());
        for (const auto& a : t.accesses()) {
            mix(a.table_id()); mix(a.key()); mix(a.page_id()); mix(a.executor());
            mix(a.reads()); mix(a.writes()); mix(a.changed());
        }
        return h;
    }

    template<class Lookup>
    size_t Intern(const Transaction& t, uint64_t hash, size_t next, Lookup lookup) {
        auto range = slots_.equal_range(hash);
        for (auto it = range.first; it != range.second; ++it) {
            const auto& old = lookup(it->second);
            if (SameTransactionKind(t, old) && SameAccesses(t, old)) return it->second;
        }
        slots_.emplace(hash, next);
        return next;
    }
};
} // namespace hybrid
