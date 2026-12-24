#include "hybrid/group_calibration.h"
#include <stdexcept>

namespace {
using namespace hybrid;
using Page = WorkloadIndex::PageKey;

struct Fixture {
    WorkloadIndex index{1};
    FixedRules candidates;

    void Visit(int home, const std::vector<Page>& pages, bool committed = true,
               bool complete = true, bool changed = true) {
        ReadReply rows;
        auto* txn = rows.add_transactions();
        txn->set_home(home);
        txn->set_committed(committed);
        txn->set_complete(complete);
        for (const auto& page : pages) {
            auto* a = txn->add_accesses();
            a->set_table_id(page.first);
            a->set_page_id(page.second);
            a->set_key(txn->accesses_size());
            a->set_writes(1);
            a->set_changed(changed);
        }
        index.Append(home, rows);
    }

    // Local writes provide an unambiguous fallback hot set. These pages
    // have no cross-node demand and must not consume the group budget.
    void AddHot(int count) {
        std::vector<Page> hot;
        for (int i = 1; i <= count; ++i) {
            hot.push_back({0, i});
            candidates[hot.back()] = 0;
        }
        for (int i = 0; i < 10; ++i) Visit(0, hot);
    }
};

void Check(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}
} // namespace

int main() {
    {
        Fixture f;
        f.AddHot(500);
        for (int g = 0; g < 150; ++g) {
            std::vector<Page> pages;
            for (int i = 1; i <= 32; ++i) {
                pages.push_back({1, 32*g+i});
                f.candidates[pages.back()] = g % 3;
            }
            f.Visit((g+1)%3, pages);
        }
        const auto picked = GroupCalibrationPages(f.index, f.candidates, 5000, 95);
        size_t hot = 0;
        for (const auto& [page, node] : picked) hot += page.first == 0;
        Check(picked.size() == 5000 && hot == 264,
              "95 percent of 5000 admits 148 complete groups of 32 and 264 hot pages");
    }
    {
        Fixture f;
        f.AddHot(1000);
        FixedRules expected = Optimizer(f.index).HotPages(f.candidates, 520);
        // Six components per target. Even though target 2 is busiest, the
        // 480-page reserve must pick five complete components per target.
        for (int node = 0; node < 3; ++node) {
            for (int g = 0; g < 6; ++g) {
                std::vector<Page> pages;
                for (int p = 1; p <= 32; ++p) {
                    const Page page{node + 1, g * 32 + p};
                    f.candidates[page] = node;
                    if (g < 5) expected[page] = node;
                    pages.push_back(page);
                }
                for (int i = 0; i <= node; ++i) f.Visit((node + 1) % 3, pages);
            }
        }
        Check(GroupCalibrationPages(f.index, f.candidates, 1000) == expected,
              "expected 15 intact groups and 520 hot pages with stable tie order");
    }
    {
        Fixture f;
        f.AddHot(7);
        // A component of three pages linked across tables and transactions.
        // Reusing page id 1 in another table must not alias the first page.
        const Page a{1,1}, b{1,2}, c{2,1}, other{1,3}, different{1,4};
        for (auto p : {a, b, c, other}) f.candidates[p] = 1;
        f.candidates[different] = 2;
        f.Visit(0, {a, b, b, different, {4,9}});
        f.Visit(0, {b, c});
        f.Visit(0, {a, other}, false);
        f.Visit(0, {b, other}, true, false);
        f.Visit(0, {c, other}, true, true, false);
        auto hot = Optimizer(f.index).HotPages(f.candidates, 4);
        for (auto p : {a, b, c}) hot[p] = 1;
        Check(GroupCalibrationPages(f.index, f.candidates, 7) == hot,
              "only successful changed co-writes to the same target should link pages");
        for (size_t limit : {0, 1, 4, 5, 100}) {
            Check(GroupCalibrationPages(f.index, f.candidates, limit) ==
                      Optimizer(f.index).HotPages(f.candidates, limit),
                  "oversized components must fall back to ordinary hot pages");
        }
    }
    {
        Fixture f;
        f.AddHot(7);
        const Page a{1,1}, b{1,2}, c{1,3}, d{1,4}, e{1,5};
        for (auto p : {a, b, c, d, e}) f.candidates[p] = 1;
        f.Visit(0, {a, b, c});
        f.Visit(0, {a, b, c});
        f.Visit(0, {d, d, d, e, e});
        auto expected = Optimizer(f.index).HotPages(f.candidates, 5);
        expected[d] = expected[e] = 1;
        Check(GroupCalibrationPages(f.index, f.candidates, 7) == expected,
              "rank by remote requests per page and return spare capacity to hot pages");
    }
}
