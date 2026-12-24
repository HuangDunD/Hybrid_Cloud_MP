#pragma once
#include <array>
#include <cstdint>
#include <ostream>
#include <random>
#include <stdexcept>

namespace pps {
// Product IDs, unlike inventory locations, only depend on the input stream.
// Prewarm must not advance the measured sequence. Hybrid phases keep advancing it.
class Orders {
    uint32_t products_, seed_, home_, lane_;
    std::mt19937 rng_;
    bool measured_ = false;
    std::array<uint32_t, 32> sample_{};
    size_t size_ = 0;

    void Seed(bool measured) {
        std::seed_seq seed{0x50505331u, seed_, home_, lane_, uint32_t(measured)};
        rng_.seed(seed);
    }
public:
    Orders(uint32_t products, uint32_t seed, uint32_t home, uint32_t lane)
        : products_(products), seed_(seed), home_(home), lane_(lane) {
        if (!products || products%3 != 0 || home>=3) throw std::invalid_argument("invalid PPS product domain");
        Seed(false);
    }
    uint32_t Next(bool measured) {
        if (measured && !measured_) {
            Seed(true);
            measured_ = true;
        }
        const auto product = 3 * std::uniform_int_distribution<uint32_t>(0, products_/3 - 1)(rng_) + home_;
        if (measured && size_ < sample_.size()) sample_[size_++] = product;
        return product;
    }
    template<class Catalog>
    void Write(std::ostream& out, const Catalog& catalog) const {
        const auto count = catalog.PPSParts(0).size();
        out << "home\tlane\tindex\tproduct";
        for (size_t i=0; i<count; ++i) out << "\tpart" << i;
        out << '\n';
        for (size_t i=0; i<size_; ++i) {
            out << home_ << '\t' << lane_ << '\t' << i << '\t' << sample_[i];
            for (auto part : catalog.PPSParts(sample_[i])) out << '\t' << part;
            out << '\n';
        }
    }
};
} // namespace pps
