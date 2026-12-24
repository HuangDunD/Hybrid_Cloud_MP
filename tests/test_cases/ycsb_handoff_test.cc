#include "workload/ycsb/handoff.h"

#include <cassert>
#include <iostream>
#include <set>
#include <sstream>

using namespace ycsb_handoff;

int main() {
    constexpr int n = 100000;
    std::vector<uint64_t> expected(n);
    std::iota(expected.begin(), expected.end(), 0);
    assert(expected == PageOrder(n, false));
    std::mt19937_64 rng(0xC0FFEEULL);
    std::shuffle(expected.begin(), expected.end(), rng);
    assert(expected == PageOrder(n, true));
    std::set<uint64_t> all;
    for (int bank = 0; bank < 8; ++bank) {
        Plan p(3, 8, n, 3, true, 5, 50, bank, false);
        assert(p.keys.size() == 384);
        for (size_t g = 0; g < p.keys.size(); ++g) for (int i = 0; i < 10; ++i) {
            auto key = p.keys[g][i];
            assert(key == expected[(bank * 3840 + 10 * g + (i + 5) % 10) * 3]);
            assert(all.insert(key).second);
        }
    }
    for (int pct : {0, 25, 50, 75, 100}) {
        Plan p(3, 8, n, 3, true, 5, pct, 0, false), shuffled = p;
        shuffled.shuffle = true;
        int count = 0;
        for (int b = 0; b < kBands; ++b) count += p.Shared(b);
        assert(count * 100 == pct * kBands);
        for (int lane = 0; lane < 8; ++lane) for (int home = 0; home < 3; ++home) {
            Cursor c(p, home, lane), r(shuffled, home, lane);
            for (int i = 0; i < 23; ++i) { r.Next(999, false); r.Finish(true); }
            int obs[kBands][kNodes] = {};
            bool differs = false;
            // Three sweeps within each UTC second, ten complete seconds.
            for (int sweep = 0; sweep < 30; ++sweep) {
                int utc = 1000 + sweep / 3;
                std::set<Keys> first, second;
                for (int b = 0; b < kBands; ++b) {
                    int tick = p.Shared(b) ? sweep : utc;
                    int shard = (home + 3 - Shift(tick + b + lane)) % 3;
                    const auto& k = c.Next(utc, true);
                    const auto& j = r.Next(utc, true);
                    assert(k == p.keys[p.Group(lane, b, shard)]);
                    ++obs[b][(home + 3 - shard) % 3];
                    first.insert(k);
                    second.insert(j);
                    differs |= k != j;
                    c.Finish(true);
                    r.Finish(false);
                }
                assert(first.size() == kBands && first == second);
            }
            assert(differs);
            for (const auto& v : obs) assert(v[0] == 15 && v[1] == 6 && v[2] == 9);
            std::ostringstream trace;
            r.Write(trace);
            assert(trace.str().find("\n999\t") == std::string::npos);
        }
    }
    // A complete sweep at a fixed second has exactly the same write keys,
    // independently of whether the templates are mixed or kept intact.
    for (int swaps : {1, 2}) for (bool shuffle : {false, true}) {
        Plan p(3, 8, n, 3, true, 5, 50, 0, shuffle);
        Plan split(3, 8, n, 3, true, 5, 50, 0, shuffle, swaps);
        for (int node = 0; node < 3; ++node) {
            Cursor c(p, node, 2), d(split, node, 2);
            for (int sweep = 0; sweep < 20; ++sweep) {
                std::multiset<uint64_t> a, b;
                for (int j = 0; j < kBands; ++j) {
                    const auto& k = c.Next(5000 + sweep / 2, true);
                    const auto& m = d.Next(5000 + sweep / 2, true);
                    assert(std::set<uint64_t>(m.begin(), m.end()).size() == 10);
                    for (int i = 0; i < 10; ++i)
                        assert((k[i] != m[i]) == (i >= 5 && i < 5 + swaps));
                    a.insert(k.begin() + 5, k.end());
                    b.insert(m.begin() + 5, m.end());
                    c.Finish(true);
                    d.Finish(true);
                }
                assert(a == b);
            }
            std::ostringstream trace;
            d.Write(trace);
            assert(trace.str().find("\tdonor_group\n") != std::string::npos);
        }
    }
    // Independent sampling permits repeats and retains the 50/20/30
    // distribution on the fast templates. Slow templates still change by UTC.
    {
        Plan sampled(3, 1, n, 3, false, 5, 50, 0, false, 0, true);
        Cursor c(sampled, 0, 0), warmed(sampled, 0, 0);
        for (int j = 0; j < 57; ++j) { warmed.Next(1000, false); warmed.Finish(true); }
        int freq[3] = {}, last = -1, repeats = 0;
        for (int j = 0; j < 100000; ++j) {
            int utc = 1000 + j / 500;
            const auto& k = c.Next(utc, true);
            assert(k == warmed.Next(utc, true));
            int group = int(k[0] / 30), band = group / 3;
            int offset = (3 - group % 3) % 3;
            if (sampled.Shared(band)) ++freq[offset];
            else assert(offset == Shift(utc + band));
            repeats += last == group;
            last = group;
            c.Finish(true);
            warmed.Finish(true);
        }
        assert(repeats > 0);
        assert(abs(freq[0]-25000)<1000 && abs(freq[1]-10000)<1000 && abs(freq[2]-15000)<1000);
    }
    assert(Shift(0) == 0 && Shift(1) == 2);
    for (int t = 0; t < 10; ++t) assert(Shift(t) != Shift(t + 1));
    for (int i = 0; i < 4; ++i) {
        bool failed = false;
        try { Plan p(i == 0 ? 2 : 3, 8, n, 3, false, i == 1 ? 0 : 5, i == 2 ? 17 : 50, i == 3 ? 8 : 0, true); }
        catch (const std::invalid_argument&) { failed = true; }
        assert(failed);
    }
    std::cout << "YCSB handoff OK\n";
}
