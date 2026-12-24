#pragma once

#include "hybrid/rules.h"
#include "util/json_config.h"
#include <limits>
#include <map>
#include <stdexcept>

namespace hybrid {
// Recheck the selected pages against the new database's prefetched index
// before releasing any workers. A valid zero-page plan has two empty arrays.
template<class Lookup>
RuleSet ReadSavedRules(const JsonConfig& file, const std::string& protocol, int nodes,
                       uint64_t version, Lookup page_keys) {
    if (!file.is_dict() || file.get("format").get_str("") != "hybrid-rules-v1" ||
        !version || file.get("version").get_uint64(0) != version ||
        file.get("protocol").get_str("") != protocol || file.get("node_count").get_int64(0) != nodes ||
        !file.get("fix_all_page_keys").is_bool())
        throw std::runtime_error("incompatible Hybrid rule file");
    const auto pages = file.get("pages"), keys = file.get("keys");
    if (!pages.is_array() || !keys.is_array() ||
        pages.size() != file.get("selected_pages").get_uint64(UINT64_MAX) ||
        keys.size() != file.get("selected_keys").get_uint64(UINT64_MAX))
        throw std::runtime_error("incomplete Hybrid rule file");
    auto check_row = [nodes](const JsonConfig& row) {
        if (!row.is_array() || row.size() != 3 || !row.get(0).is_uint64() ||
            row.get(0).get_uint64() > std::numeric_limits<int>::max() ||
            !row.get(1).is_uint64() || !row.get(2).is_uint64() ||
            row.get(2).get_uint64() >= static_cast<uint64_t>(nodes))
            throw std::runtime_error("invalid Hybrid rule row");
    };
    using Page = std::pair<int, int>;
    std::map<Page, size_t> hits;
    std::map<std::pair<int, uint64_t>, std::pair<Page, int>> expected;
    for (size_t i = 0; i < pages.size(); ++i) {
        const auto row = pages.get(i);
        check_row(row);
        if (!row.get(1).get_uint64() || row.get(1).get_uint64() > std::numeric_limits<int>::max())
            throw std::runtime_error("invalid Hybrid page");
        const Page page{row.get(0).get_int64(), row.get(1).get_int64()};
        const auto* values = page_keys(page.first, page.second);
        if (!values || values->empty() || !hits.emplace(page, 0).second)
            throw std::runtime_error("missing or duplicate Hybrid page");
        for (auto key : *values)
            if (!expected.emplace(std::make_pair(page.first, key),
                                  std::make_pair(page, row.get(2).get_int64())).second)
                throw std::runtime_error("duplicate Hybrid index key");
    }
    RuleSet rules;
    rules.set_version(version);
    rules.set_protocol(protocol);
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto row = keys.get(i);
        check_row(row);
        const int table = row.get(0).get_int64(), target = row.get(2).get_int64();
        const auto key = row.get(1).get_uint64();
        auto found = expected.find({table, key});
        if (found == expected.end() || found->second.second != target)
            throw std::runtime_error("duplicate Hybrid key or page layout mismatch");
        ++hits.at(found->second.first);
        expected.erase(found);
        auto* rule = rules.add_keys();
        rule->set_table_id(table);
        rule->set_key(key);
        rule->set_target(target);
    }
    if (file.get("fix_all_page_keys").get_bool() && !expected.empty())
        throw std::runtime_error("incomplete Hybrid page coverage");
    for (const auto& entry : hits)
        if (!entry.second) throw std::runtime_error("Hybrid page has no keys");
    return rules;
}
} // namespace hybrid
