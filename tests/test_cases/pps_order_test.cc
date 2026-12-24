#include "workload/pps/orders.h"
#include <algorithm>
#include <cassert>
#include <sstream>
#include <string>
#include <vector>

struct Catalog {
    unsigned items = 6;
    std::vector<uint32_t> PPSParts(uint32_t id) const {
        std::vector<uint32_t> result;
        for (unsigned i = 0; i < items; ++i) result.push_back(id+i);
        return result;
    }
};

int main() {
    for (unsigned n : {300, 1500, 6000}) {
        for (unsigned home=0; home<3; ++home) {
            pps::Orders cold(n,42,home,0), warm(n,42,home,0), other(n,42,home,1);
            for (int i=0; i<109; ++i) warm.Next(false);
            bool distinct=false;
            std::vector<unsigned> seen(n/3);
            for (int i=0; i<90000; ++i) {
                auto product=cold.Next(true);
                assert(product==warm.Next(true));
                assert(product%3==home && product<n);
                ++seen[product/3];
                distinct |= product!=other.Next(true);
            }
            assert(distinct && *std::min_element(seen.begin(),seen.end())>0);
            std::ostringstream a,b;
            cold.Write(a,Catalog{});
            warm.Write(b,Catalog{});
            const auto text=a.str();
            assert(text==b.str() && std::count(text.begin(),text.end(),'\n')==33);
        }
    }
    for (unsigned n : {0, 4}) {
        try { pps::Orders invalid(n,42,0,0); assert(false); }
        catch (const std::invalid_argument&) {}
    }
    pps::Orders sample(300,42,1,0);
    const auto product = sample.Next(true);
    for (unsigned items : {1, 6, 12, 24}) {
        std::ostringstream out, header, row;
        sample.Write(out,Catalog{items});
        header << "home\tlane\tindex\tproduct";
        row << "1\t0\t0\t" << product;
        for (unsigned i = 0; i < items; ++i) {
            header << "\tpart" << i;
            row << '\t' << product+i;
        }
        assert(out.str() == header.str() + "\n" + row.str() + "\n");
    }
}
