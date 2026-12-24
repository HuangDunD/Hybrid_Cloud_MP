#pragma once

#include <functional>
#include <map>
#include <stdexcept>
#include "hybrid/cost_evaluator.h"

namespace hybrid {
inline constexpr int kPageBatchSize = 512;

// The benchmark's prefetched index covers every slot, including keys absent
// from the Fusion sample. Check each reply before publishing a single rule.
inline RuleSet FullPageRules(const WorkloadIndex& baseline, const FixedRules& pages,
                             uint64_t version, const std::string& protocol,
                             const std::function<void(const PageKeysRequest&, PageKeysReply&)>& lookup) {
    std::map<std::pair<int, uint64_t>, int> key_pages;
    auto next = pages.begin();
    while (next != pages.end()) {
        PageKeysRequest request;
        for (; next != pages.end() && request.pages_size() < kPageBatchSize; ++next) {
            auto* page = request.add_pages();
            page->set_table_id(next->first.first);
            page->set_page_id(next->first.second);
        }
        PageKeysReply reply;
        lookup(request, reply);
        if (!reply.error().empty()) throw std::runtime_error(reply.error());
        if (reply.pages_size() != request.pages_size())
            throw std::runtime_error("incomplete Hybrid page index reply");
        for (int i = 0; i < request.pages_size(); ++i) {
            const auto& wanted = request.pages(i);
            const auto& row = reply.pages(i);
            const int table = wanted.table_id(), page = wanted.page_id();
            if (row.page().table_id() != table || row.page().page_id() != page || !row.keys_size())
                throw std::runtime_error("wrong or empty Hybrid page index reply");
            for (auto key : row.keys())
                if (!key_pages.emplace(std::make_pair(table, key), page).second)
                    throw std::runtime_error("duplicate key in Hybrid page index");
            for (auto txn : baseline.Pages().at({table, page}).transactions)
                for (const auto& access : baseline.Transactions()[txn].record.accesses()) {
                    if (access.table_id() != table || access.page_id() != page) continue;
                    const auto found = key_pages.find({table, access.key()});
                    if (found == key_pages.end() || found->second != page)
                        throw std::runtime_error("Hybrid page index disagrees with observed key");
                }
        }
    }
    RuleSet result;
    result.set_version(version);
    result.set_protocol(protocol);
    for (const auto& [key, page] : key_pages) {
        auto* rule = result.add_keys();
        rule->set_table_id(key.first);
        rule->set_key(key.second);
        rule->set_target(pages.at({key.first, page}));
    }
    return result;
}
} // namespace hybrid
