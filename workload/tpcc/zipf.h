#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tpcc {
// Ranks are stable under a shuffle of slots. The owner comes from the actual
// warehouse page, which can differ between the page and key layouts.
class WarehouseDomain {
public:
    void Reset(const std::vector<std::vector<uint64_t>>& by_node) {
        groups_.clear();
        size_t total = 0;
        for (const auto& rows : by_node) total += rows.size();
        if (!total) throw std::invalid_argument("empty TPCC warehouse domain");
        positions_.assign(total + 1, {});
        home_.resize(by_node.size());
        for (size_t n = 0; n < by_node.size(); ++n) {
            if (by_node[n].empty()) continue;
            home_[n] = groups_.size();
            groups_.push_back(by_node[n]);
            auto& rows = groups_.back();
            std::sort(rows.begin(), rows.end());
            for (size_t i = 0; i < rows.size(); ++i) {
                auto& pos = positions_.at(rows[i]);
                if (!rows[i] || pos.rank) throw std::invalid_argument("invalid TPCC warehouse ID");
                pos = {home_[n], i + 1};
            }
        }
        for (size_t n = 0; n < by_node.size(); ++n)
            if (by_node[n].empty()) home_[n] = n % groups_.size();
    }
    size_t count() const { return positions_.size() - 1; }
    size_t owners() const { return groups_.size(); }
    size_t home(unsigned node) const { return home_.at(node); }
    size_t size(unsigned group) const { return groups_.at(group).size(); }
    uint64_t id(unsigned group, size_t offset) const { return groups_.at(group).at(offset); }
    size_t owner(uint64_t id) const { return positions_.at(id).group; }
    size_t rank(uint64_t id) const { return positions_.at(id).rank; }
private:
    struct Position { size_t group, rank; };
    std::vector<std::vector<uint64_t>> groups_;
    std::vector<size_t> home_;
    std::vector<Position> positions_;
};

// A prefix of the same CDF serves warehouses, districts, customers and items.
// Each worker supplies its own uniform draw, so the shared table stays read-only.
class ZipfRanks {
public:
    void Configure(std::size_t count, double theta) {
        if (count == 0 || !std::isfinite(theta) || theta < 0 || theta > 1)
            throw std::invalid_argument("TPCC Zipf requires keys and theta in [0, 1]");
        cumulative_.resize(count);
        double total = 0;
        for (std::size_t i = 0; i < count; ++i) {
            total += std::pow(static_cast<double>(i + 1), -theta);
            cumulative_[i] = total;
        }
    }

    bool enabled() const { return !cumulative_.empty(); }

    std::size_t Offset(std::size_t count, double uniform) const {
        if (count == 0 || count > cumulative_.size())
            throw std::out_of_range("invalid TPCC Zipf domain size");
        const auto begin = cumulative_.begin();
        // The last rank also covers any rounding at the upper endpoint.
        return std::upper_bound(begin, begin + count - 1, uniform * cumulative_[count - 1]) - begin;
    }

private:
    std::vector<double> cumulative_;
};
}  // namespace tpcc
