#include "workload/smallbank/payment.h"
#include <cassert>
#include <sstream>

using namespace smallbank_payment;

int main() {
    // Keep both old loader orders. Logical ranges cover all accounts, including a tail.
    auto order = CheckingOrder(101, false);
    for (size_t i = 0; i < order.size(); ++i) assert(order[i] == i);
    std::mt19937_64 original(0xC0FFEE02ULL);
    std::shuffle(order.begin(), order.end(), original);
    Plan p(101, 3, true, 0.8);
    assert(p.accounts == order);
    assert(p.Boundary(0) == 0 && p.Boundary(1) == 33 &&
           p.Boundary(2) == 67 && p.Boundary(3) == 101);
    for (int home = 0; home < 3; ++home) {
        Cursor a(p, home, 0), b(p, home, 0), other(p, home, 1);
        for (int i = 0; i < 537; ++i) a.Next(false);
        std::array<int,101> payers{}, payees{};
        bool different = false;
        for (int i = 0; i < 50000; ++i) {
            const auto x = a.Next(true), y = b.Next(true), z = other.Next(true);
            assert(x.payer == y.payer && x.payee == y.payee);
            different |= x.payer != z.payer || x.payee != z.payee;
            assert(x.payer < 101 && x.payee < 101 && x.payer != x.payee);
            ++payers[x.payer];
            ++payees[x.payee];
        }
        assert(different);
        for (size_t i = 0; i < order.size(); ++i) {
            const auto n = payers[order[i]];
            if (i >= p.Boundary(home) && i < p.Boundary(home + 1))
                assert(n > 1200 && n < 1800);
            else
                assert(n == 0);
            assert(payees[i] > 0);
        }
        assert(payees[0] > 20 * payees[100]);
        std::ostringstream x, y;
        a.Write(x);
        b.Write(y);
        assert(x.str() == y.str());
        std::istringstream rows(x.str());
        std::string header;
        std::getline(rows, header);
        assert(header == "home\tlane\tindex\tpayer\tpayee");
        int h, lane, index;
        uint32_t from, to;
        int count = 0;
        Cursor replay(p, home, 0);
        while (rows >> h >> lane >> index >> from >> to) {
            const auto sample = replay.Next(true);
            assert(h == home && lane == 0 && index == count);
            assert(from == sample.payer && to == sample.payee);
            ++count;
        }
        assert(count == 32);
    }
    for (const double theta : {0., 1., 1.1, 100.}) {
        Plan two(2, 2, false, theta);
        for (int home = 0; home < 2; ++home) {
            Cursor c(two, home, 0);
            const auto pair = c.Next(true);
            assert(pair.payer == unsigned(home) && pair.payee == unsigned(1-home));
        }
    }
    bool invalid = false;
    try { Plan too_small(2, 3, false, 0.8); }
    catch (const std::invalid_argument&) { invalid = true; }
    assert(invalid);
}
