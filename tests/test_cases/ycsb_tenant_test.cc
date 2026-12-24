#include "workload/ycsb/tenant.h"
#include <cassert>
#include <sstream>

using namespace ycsb_tenant;

int main() {
    {
        const Plan matched(3, 28800, 100, .6, 42, ParseWritePattern("matched"));
        const Plan single(3, 28800, 100, .6, 42, ParseWritePattern("single"));
        const Plan split(3, 28800, 100, .6, 42, ParseWritePattern("split"));
        for (int home = 0; home < 3; ++home) {
            Cursor a(matched, home, 2), b(single, home, 2), c(split, home, 2), d(single, home, 2);
            for (int i=0; i<101; ++i) b.Next(false);
            int counts[3]{}, all_three = 0;
            for (int i=0; i<12000; ++i) {
                const auto x=a.Next(true), y=b.Next(true), z=c.Next(true);
                assert(y == d.Next(true));
                int primary = y[3]%3;
                ++counts[primary];
                int distribution[3]{}, random[3]{};
                for (size_t j=0; j<x.size(); ++j) {
                    assert(x[j]/kRows == x[0]/kRows);
                    assert(y[j]/3 == x[j]/3 && z[j]/3 == x[j]/3);
                    for (size_t k=0; k<j; ++k) assert(x[k]/3 != x[j]/3);
                    if (j<3) assert(x[j] == y[j] && x[j] == z[j]);
                    else {
                        assert(y[j]%3 == primary);
                        ++distribution[z[j]%3];
                        ++random[x[j]%3];
                    }
                }
                assert(distribution[primary] == 5);
                assert(distribution[(primary+1)%3] == 2 || distribution[(primary+2)%3] == 2);
                all_three += random[0] && random[1] && random[2];
            }
            for (int n : counts) assert(std::abs(n-4000)<300);
            assert(all_three>9300 && all_three<10400);
        }
        bool invalid = false;
        try { ParseWritePattern("bad"); } catch (const std::invalid_argument&) { invalid=true; }
        assert(invalid);
        for (const int pct : {0, 80, 100}) {
            const Plan custom(3,28800,100,.6,42,WritePattern::Single,pct);
            Cursor a(single,1,3), b(custom,1,3);
            int n[3]{};
            for(int i=0; i<10000; ++i) {
                auto x=a.Next(true), y=b.Next(true);
                ++n[y[3]%3];
                for(int j=0; j<10; ++j) {
                    assert(x[j]/3 == y[j]/3);
                    if(j<3) assert(x[j]==y[j]);
                    else assert(y[j]%3 == y[3]%3);
                }
            }
            assert(std::abs(n[1]-100*pct)<180 && std::abs(n[0]-n[2])<350);
            if(pct==0 || pct==100) assert(n[1]==100*pct);
        }
        for (int pct : {-2,101}) {
            bool rejected=false;
            try { Plan bad(3,28800,50,.6,42,WritePattern::Single,pct); }
            catch(const std::invalid_argument&) { rejected=true; }
            assert(rejected);
        }
        invalid=false;
        try { Plan bad(3,28800,50,.6,42,WritePattern::Split,80); }
        catch(const std::invalid_argument&) { invalid=true; }
        assert(invalid);
    }
    Plan half(3, 28800, 50, .6, 42), local(3, 28800, 0, .6, 42),
         shared(3, 28800, 100, .6, 42), uniform(3, 28800, 50, 0., 43);
    for (int home = 0; home < kNodes; ++home) {
        Cursor a(half, home, 0), b(half, home, 0), c(local, home, 0), d(shared, home, 0);
        Cursor other(half, home, 1), flat(uniform, home, 0);
        for (int i = 0; i < 341; ++i) a.Next(false);
        std::array<int, kTenants> visits{};
        std::array<int, 3> origins{};
        int hot = 0, hot_writes = 0, flat_hot = 0;
        for (int i = 0; i < 50000; ++i) {
            auto keys = a.Next(true);
            assert(keys == b.Next(true));
            if (!i) assert(keys != other.Next(true));
            const auto priv = c.Next(true), all = d.Next(true), u = flat.Next(true);
            const int t = keys[0] / kRows;
            assert(t < kTenants && priv[0] / kRows % 3 == unsigned(home));
            assert(keys == (t < 150 ? all : priv));
            ++origins[(all[0] / kRows + 3 - home) % 3];
            ++visits[t];
            const auto first = half.keys[t][0];
            hot += std::count(keys.begin(), keys.end(), first);
            hot_writes += std::count(keys.begin() + 5, keys.end(), first);
            flat_hot += std::count(u.begin(), u.end(), uniform.keys[u[0]/kRows][0]);
            for (auto key : keys) assert(key / kRows == unsigned(t));
            std::sort(keys.begin(), keys.end());
            assert(std::adjacent_find(keys.begin(), keys.end()) == keys.end());
        }
        for (int t = 0; t < kTenants; ++t) {
            const int mean = t < 150 ? (t % 3 == home ? 250 : 125) : (t % 3 == home ? 500 : 0);
            assert(mean ? std::abs(visits[t] - mean) < mean / 2 : visits[t] == 0);
        }
        assert(std::abs(origins[0] - 25000) < 600);
        assert(std::abs(origins[1] - 12500) < 600 && std::abs(origins[2] - 12500) < 600);
        assert(flat_hot > 4600 && flat_hot < 5700 && hot > 3 * flat_hot);
        assert(std::abs(2 * hot_writes - hot) < 700);
        std::ostringstream x, y;
        a.Write(x);
        b.Write(y);
        const auto rows = x.str();
        assert(rows == y.str() && std::count(rows.begin(), rows.end(), '\n') == 33);
    }
    for (int shared : {-1, 101}) {
        bool invalid = false;
        try { Plan bad(3, 28800, shared, .6, 42); }
        catch (const std::invalid_argument&) { invalid = true; }
        assert(invalid);
    }
}
