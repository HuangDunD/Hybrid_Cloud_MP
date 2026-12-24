#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <numeric>
#include <ostream>
#include <random>
#include <stdexcept>
#include <string_view>

namespace ycsb_tenant {

constexpr int kNodes = 3;
constexpr int kTenantsPerNode = 100;
constexpr int kRows = 96;
constexpr int kTenants = kNodes * kTenantsPerNode;
using Keys = std::array<uint64_t, 10>;
enum class WritePattern { Random, Matched, Single, Split };
inline WritePattern ParseWritePattern(std::string_view name) {
    if (name == "random") return WritePattern::Random;
    if (name == "matched") return WritePattern::Matched;
    if (name == "single") return WritePattern::Single;
    if (name == "split") return WritePattern::Split;
    throw std::invalid_argument("unknown tenant write pattern");
}

// Tenant t has preferred origin t % 3. Tenants come in triples, one per
// preferred origin, so sharing a triple keeps the expected load balanced.
struct Plan {
    const int shared_percent;
    const uint32_t seed;
    const WritePattern pattern;
    const int write_local_percent;  // -1 chooses the primary uniformly, independent of origin
    std::array<double, kRows> cumulative{};
    std::array<std::array<uint64_t, kRows>, kTenants> keys{};

    Plan(int nodes, int count, int shared, double theta, uint32_t workload_seed,
         WritePattern writes = WritePattern::Random, int local_percent = -1)
        : shared_percent(shared), seed(workload_seed), pattern(writes), write_local_percent(local_percent) {
        if (nodes != kNodes || count != kTenants * kRows || shared < 0 || shared > 100 ||
            local_percent < -1 || local_percent > 100 || (local_percent >= 0 && writes != WritePattern::Single) ||
            !(theta >= 0 && theta < 1))
            throw std::invalid_argument("invalid YCSB tenant parameters");
        double sum = 0;
        for (int i = 0; i < kRows; ++i)
            cumulative[i] = sum += std::pow(i + 1., -theta);
        // Avoid making the lowest key of every tenant the hottest record.
        // The permutation never consults storage layout or routing tables.
        std::mt19937_64 rng(seed);
        for (int t = 0; t < kTenants; ++t) {
            std::iota(keys[t].begin(), keys[t].end(), uint64_t(t * kRows));
            std::shuffle(keys[t].begin(), keys[t].end(), rng);
        }
    }
};

class Cursor {
    const Plan& plan_;
    const int home_, lane_;
    std::mt19937_64 rng_;
    std::mt19937_64 slots_;
    bool measuring_ = false;
    std::array<Keys, 32> sample_{};
    size_t size_ = 0;

    void Seed(bool measured) {
        std::seed_seq seed{0x59435342u, plan_.seed, uint32_t(home_), uint32_t(lane_), uint32_t(measured)};
        rng_.seed(seed);
        if (plan_.pattern != WritePattern::Random) {
            std::seed_seq slots{0x57524954u, plan_.seed, uint32_t(home_), uint32_t(lane_), uint32_t(measured)};
            slots_.seed(slots);
        }
    }

    void AssignWriteSlots(Keys& keys) {
        // Each logical triple has one key of each residue mod 3. By default
        // the primary is independent of origin. Explicit locality is a
        // separate single-writer control and never changes the page stream.
        std::uniform_int_distribution<int> owner(0, kNodes - 1);
        int primary;
        if (plan_.write_local_percent < 0) {
            primary = owner(slots_);
        } else {
            const int draw = std::uniform_int_distribution<int>(0, 199)(slots_);
            primary = draw < 2 * plan_.write_local_percent ? home_ : (home_ + 1 + draw % 2) % kNodes;
        }
        const int secondary = (primary + std::uniform_int_distribution<int>(1, 2)(slots_)) % kNodes;
        std::array<int, 7> split{primary, primary, primary, primary, primary, secondary, secondary};
        std::shuffle(split.begin(), split.end(), slots_);
        for (size_t j = 0; j < split.size(); ++j) {
            const int random_slot = owner(slots_);
            const int slot = plan_.pattern == WritePattern::Single ? primary :
                             plan_.pattern == WritePattern::Split ? split[j] : random_slot;
            auto& key = keys[j + 3];
            key = key / kNodes * kNodes + slot;
        }
    }

public:
    Cursor(const Plan& plan, int home, int lane) : plan_(plan), home_(home), lane_(lane) {
        if (home < 0 || home >= kNodes || lane < 0)
            throw std::invalid_argument("invalid YCSB tenant worker");
        Seed(false);
    }

    Keys Next(bool measured) {
        if (measured && !measuring_) {
            Seed(true);
            measuring_ = true;
        }
        const int triple = std::uniform_int_distribution<int>(0, kTenantsPerNode - 1)(rng_);
        // Consume the same random draws across sharing ratios. Only the tenant
        // choice changes. For a shared triple the offsets are 0, 0, 1, 2.
        const int draw = std::uniform_int_distribution<int>(0, 3)(rng_);
        const int shift = triple < plan_.shared_percent ? std::max(0, draw - 1) : 0;
        const auto& pool = plan_.keys[triple * kNodes + (home_ + shift) % kNodes];
        const auto& cdf = plan_.cumulative;
        Keys keys;
        for (auto it = keys.begin(); it != keys.end(); ) {
            const double u = 1.0 - std::generate_canonical<double, 53>(rng_);
            const auto rank = std::lower_bound(cdf.begin(), cdf.end(), u * cdf.back()) - cdf.begin();
            const auto key = pool[rank];
            if (plan_.pattern == WritePattern::Random) {
                if (std::find(keys.begin(), it, key) == it) *it++ = key;
            } else {
                // Keep the tenant and the page draws independent of write
                // concentration. One access per triple avoids duplicate keys.
                if (std::none_of(keys.begin(), it, [key](uint64_t k) { return k/kNodes == key/kNodes; }))
                    *it++ = key;
            }
        }
        // Ordinary YCSB puts reads first. Randomize roles to give hot keys
        // and cold keys the same conditional probability of being written.
        std::shuffle(keys.begin(), keys.end(), rng_);
        if (plan_.pattern != WritePattern::Random) AssignWriteSlots(keys);
        if (measured && size_ < sample_.size()) sample_[size_++] = keys;
        return keys;
    }

    void Write(std::ostream& out) const {
        out << "home\tlane\tindex\ttenant";
        for (size_t i = 0; i < Keys{}.size(); ++i) out << "\tkey" << i;
        out << '\n';
        for (size_t i = 0; i < size_; ++i) {
            out << home_ << '\t' << lane_ << '\t' << i << '\t' << sample_[i][0] / kRows;
            for (auto key : sample_[i]) out << '\t' << key;
            out << '\n';
        }
    }
};
} // namespace ycsb_tenant
