#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <ostream>
#include <random>
#include <stdexcept>
#include <vector>

namespace ycsb_handoff {

// Both the ordinary page-routed loader and the generator use this ordering.
// Key-routed Cornus still uses its own physical layout but receives identical
// logical transaction templates. Never choose a key from an executor's cache.
inline std::vector<uint64_t> PageOrder(int count, bool shuffled) {
    std::vector<uint64_t> keys(count);
    std::iota(keys.begin(), keys.end(), uint64_t{0});
    if (shuffled) {
        std::mt19937_64 rng(0xC0FFEEULL);
        std::shuffle(keys.begin(), keys.end(), rng);
    }
    return keys;
}

constexpr int kNodes = 3;
constexpr int kBands = 16;
constexpr int kOperations = 10;
using Keys = std::array<uint64_t, kOperations>;

// The same rotation in both classes. A template in shard zero is issued
// by nodes 0,2,0,1,...  The shift always changes, including at wraparound.
inline int Shift(uint64_t tick) {
    constexpr int offsets[] = {0,2,0,1,0,2,0,1,0,2};
    return offsets[tick % 10];
}

struct Plan {
    int threads;
    int percent;
    int bank;
    bool shuffle;
    int swap_writes;
    bool independent;
    std::vector<Keys> keys;

    Plan(int nodes, int workers, int count, int rows_per_page, bool random_layout,
         int writes, int shared_percent, int page_bank, bool shuffle_order, int swap = 0, bool sample = false)
        : threads(workers), percent(shared_percent), bank(page_bank), shuffle(shuffle_order),
          swap_writes(swap), independent(sample) {
        if (nodes != kNodes || threads < 1 || rows_per_page < 1 || count < 1 ||
            writes < 1 || writes >= kOperations || percent < 0 || percent > 100 ||
            percent % 25 || bank < 0)
            throw std::invalid_argument("invalid YCSB handoff parameters");
        if (swap < 0 || swap > 2 || (swap && (writes != 5 || percent != 50)))
            throw std::invalid_argument("swapping writes requires 50% shared templates and five writes");
        if (shuffle && independent)
            throw std::invalid_argument("choose either shuffled sweeps or independent draws");
        const uint64_t bundles = uint64_t(threads) * kBands * kNodes;
        const uint64_t pages = bundles * kOperations;
        const uint64_t full_pages = count / rows_per_page;
        if (uint64_t(bank) >= full_pages / pages)
            throw std::invalid_argument("YCSB handoff page bank exceeds the full pages in the table");
        const auto order = PageOrder(count, random_layout);
        keys.resize(bundles);
        for (uint64_t group = 0; group < bundles; ++group) {
            for (int i = 0; i < kOperations; ++i) {
                // Writes use the first pages in each ten-page bundle. The
                // existing YCSB client still executes reads before writes.
                const auto page = bank * pages + group * kOperations + (i + writes) % kOperations;
                keys[group][i] = order[page * rows_per_page];
            }
        }
    }

    bool Shared(int band) const {
        // At 50% every second template is shared, even for short prefixes.
        return ((band % 2) * 50 + (band / 2 % 2) * 25) < percent;
    }
    int Group(int lane, int band, int shard) const {
        return (lane * kBands + band) * kNodes + shard;
    }
};

// Private to one pinned worker. No cross-node synchronization on the request
// path. Seconds are UTC Unix seconds sampled at transaction issue, never
// measured relative to independent worker or optimizer start times.
class Cursor {
    struct Second {
        uint64_t utc;
        std::array<uint64_t, kBands * kNodes * kNodes> attempts{};
        std::array<uint64_t, kBands * kNodes * kNodes> commits{};
    };
    const Plan& plan_;
    int home_, lane_;
    uint64_t draws_ = 0;
    std::array<int, kBands> order_{};
    std::mt19937_64 rng_;
    std::vector<Second> history_;
    Keys mixed_{};
    int current_ = -1;
    bool measuring_ = false;

    void ResetOrder() {
        draws_ = 0;
        std::iota(order_.begin(), order_.end(), 0);
        rng_.seed(0x5eed1234ULL + plan_.Group(lane_, 0, home_) + plan_.keys.size() * plan_.bank);
    }
public:
    Cursor(const Plan& plan, int home, int lane)
        : plan_(plan), home_(home), lane_(lane) {
        if (home < 0 || home >= kNodes || lane < 0 || lane >= plan.threads)
            throw std::invalid_argument("invalid YCSB handoff worker");
        ResetOrder();
    }

    const Keys& Next(uint64_t utc, bool measured) {
        if (measured && !measuring_) {
            // A different warm-up rate must not shift the measured sequence.
            measuring_ = true;
            ResetOrder();
        }
        const int pos = draws_ % kBands;
        const uint64_t sweep = draws_++ / kBands;
        if (plan_.shuffle && pos == 0) std::shuffle(order_.begin(), order_.end(), rng_);
        // Sampling with replacement drops both the one-per-sweep quota and
        // the deterministic rotation of fast pages, preserving their marginals.
        const int band = plan_.independent ? std::uniform_int_distribution<int>(0, kBands - 1)(rng_) : order_[pos];
        const uint64_t fast_tick = plan_.independent ? std::uniform_int_distribution<int>(0, 9)(rng_) : sweep;
        auto source_shard = [&](int b) {
            const uint64_t tick = plan_.Shared(b) ? fast_tick : utc;
            return (home_ + kNodes - Shift(tick + b + lane_)) % kNodes;
        };
        const int shard = source_shard(band);
        const int other = plan_.swap_writes ? source_shard(band ^ 1) : shard;
        if (measured) {
            if (history_.empty() || history_.back().utc != utc) history_.push_back(Second{utc});
            current_ = (band * kNodes + shard) * kNodes + other;
            ++history_.back().attempts[current_];
        }
        const auto& original = plan_.keys[plan_.Group(lane_, band, shard)];
        if (!plan_.swap_writes) return original;
        // Exchange the same write positions in each even/odd template pair.
        // Both schedules use THIS request's issue time, also at a UTC boundary.
        const auto& donor = plan_.keys[plan_.Group(lane_, band ^ 1, other)];
        mixed_ = original;
        std::copy_n(donor.begin() + 5, plan_.swap_writes, mixed_.begin() + 5);
        return mixed_;
    }
    void Finish(bool committed) {
        if (current_ >= 0 && committed) ++history_.back().commits[current_];
        current_ = -1;
    }
    void Write(std::ostream& out) const {
        out << "utc_second\thome\tlane\tband\tshard\tshared\tgroup\tlast_write_key\tattempts\tcommits";
        if (plan_.swap_writes) out << "\tdonor_group";
        out << '\n';
        for (const auto& row : history_) for (int j = 0; j < kBands * kNodes * kNodes; ++j) {
            if (!row.attempts[j]) continue;
            const int band = j / (kNodes * kNodes), shard = j / kNodes % kNodes;
            const int group = plan_.Group(lane_, band, shard);
            out << row.utc << '\t' << home_ << '\t' << lane_ << '\t' << band << '\t' << shard
                << '\t' << plan_.Shared(band) << '\t' << group << '\t' << plan_.keys[group].back()
                << '\t' << row.attempts[j] << '\t' << row.commits[j];
            if (plan_.swap_writes) out << '\t' << plan_.Group(lane_, band ^ 1, j % kNodes);
            out << '\n';
        }
    }
};
}  // namespace ycsb_handoff
