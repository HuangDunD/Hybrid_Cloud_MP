#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

// A prefix of the same CDF serves all node and table domains.
// Each worker supplies its own uniform draw, so the shared table stays read-only.
class FiniteZipf {
public:
    void Configure(std::size_t count, double theta) {
        if (count == 0 || !std::isfinite(theta) || theta < 0)
            throw std::invalid_argument("Finite Zipf requires keys and nonnegative theta");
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
            throw std::out_of_range("invalid Zipf domain size");
        const auto begin = cumulative_.begin();
        // The last rank also covers any rounding at the upper endpoint.
        return std::upper_bound(begin, begin + count - 1, uniform * cumulative_[count - 1]) - begin;
    }

private:
    std::vector<double> cumulative_;
};
