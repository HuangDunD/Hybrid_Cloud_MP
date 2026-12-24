#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <numeric>
#include <ostream>
#include <random>
#include <stdexcept>
#include <vector>

namespace smallbank_payment {

// This is the original CHECKING load order, before a storage engine chooses
// pages or key owners. The logical payer population is identical in all modes.
inline std::vector<uint32_t> CheckingOrder(uint32_t count, bool shuffled) {
    std::vector<uint32_t> order(count);
    std::iota(order.begin(), order.end(), 0u);
    if (shuffled) {
        std::mt19937_64 rng(0xC0FFEE02ULL);
        std::shuffle(order.begin(), order.end(), rng);
    }
    return order;
}

struct Payment {
    uint32_t payer, payee;
};

struct Plan {
    const int nodes;
    const std::vector<uint32_t> accounts;
    std::vector<double> cumulative;

    Plan(uint32_t count, int machines, bool shuffled, double theta)
        : nodes(machines), accounts(CheckingOrder(count, shuffled)) {
        if (nodes <= 0 || count < 2 || count < static_cast<uint32_t>(nodes) ||
            !std::isfinite(theta) || theta < 0)
            throw std::invalid_argument("invalid SmallBank payment parameters");
        // Accumulate in reverse rank order so that excluding the hottest
        // account is exact, even at skew levels where rejection would stall.
        cumulative.reserve(count);
        double sum = 0;
        for (uint32_t rank = count; rank > 0; --rank) {
            sum += std::pow(double(rank), -theta);
            cumulative.push_back(sum);
        }
    }

    size_t Boundary(int node) const {
        return accounts.size() * node / nodes;
    }
};

class Cursor {
    const Plan& plan_;
    const int home_, lane_;
    std::mt19937_64 rng_;
    std::uniform_int_distribution<size_t> payer_index_;
    bool measuring_ = false;
    std::array<Payment, 32> sample_{};
    size_t size_ = 0;

    void Seed(bool measured) {
        std::seed_seq seed{0x53425059u, uint32_t(home_), uint32_t(lane_), uint32_t(measured)};
        rng_.seed(seed);
        payer_index_.reset();
    }

public:
    Cursor(const Plan& plan, int home, int lane) : plan_(plan), home_(home), lane_(lane) {
        if (home < 0 || home >= plan.nodes || lane < 0)
            throw std::invalid_argument("invalid SmallBank payment worker");
        payer_index_ = std::uniform_int_distribution<size_t>(plan.Boundary(home), plan.Boundary(home + 1) - 1);
        Seed(false);
    }

    Payment Next(bool measured) {
        if (measured && !measuring_) {
            Seed(true);
            measuring_ = true;
        }
        const uint32_t payer = plan_.accounts[payer_index_(rng_)];
        const auto& cdf = plan_.cumulative;
        const auto end = cdf.end() - (payer == 0);
        uint32_t payee;
        do {
            const double u = 1.0 - std::generate_canonical<double, 53>(rng_);
            const auto it = std::lower_bound(cdf.begin(), end, u * *(end - 1));
            payee = static_cast<uint32_t>(cdf.end() - it - 1);
        } while (payee == payer);
        const Payment pair{payer, payee};
        if (measured && size_ < sample_.size()) sample_[size_++] = pair;
        return pair;
    }

    void Write(std::ostream& out) const {
        out << "home\tlane\tindex\tpayer\tpayee\n";
        for (size_t i = 0; i < size_; ++i) {
            out << home_ << '\t' << lane_ << '\t' << i << '\t'
                << sample_[i].payer << '\t' << sample_[i].payee << '\n';
        }
    }
};

} // namespace smallbank_payment
