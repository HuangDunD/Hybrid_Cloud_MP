#include <unordered_set>
#include "tpcc/zipf_heat.h"

int main() {
    using Table = TPCCTableType;
    tpcc::WarehouseDomain warehouses;
    warehouses.Reset({{4, 2}, {}, {3, 1, 5}});
    CHECK_EQ(warehouses.owners(), 2u);
    CHECK_EQ(warehouses.id(warehouses.home(0), 0), 2u);
    CHECK_EQ(warehouses.id(warehouses.home(2), 2), 5u);
    CHECK_EQ(warehouses.rank(3), 2u);
    CHECK_LT(warehouses.home(1), warehouses.owners());
    const tpcc::RowHeat heat(warehouses, {5, 10, 100}, .95, .8, .8);
    // W2 and W4 belong to the same owner and have rank 1 and 2.
    // Item 2 at W2 and item 1 at W4 therefore have identical joint weight.
    CHECK_EQ(heat.Score(Table::kStockTable, 202), heat.Score(Table::kStockTable, 401));
    CHECK_GT(heat.Score(Table::kStockTable, 201), heat.Score(Table::kStockTable, 101));
    const std::vector<uint64_t> rows{402, 401, 202, 201};
    std::unordered_set<uint64_t> hot;
    auto identity = [](uint64_t key) { return key; };
    tpcc::AddHottestRows(heat, Table::kStockTable, rows, 2, identity, hot);
    CHECK(hot == std::unordered_set<uint64_t>({201, 202}));
    hot.clear();
    tpcc::AddHottestRows(heat, Table::kStockTable, rows, 0, identity, hot);
    CHECK(hot.empty());
    tpcc::AddHottestRows(heat, Table::kStockTable, rows, 100, identity, hot);
    CHECK_EQ(hot.size(), rows.size());
    const uint64_t district = 2 * 5 + 1;
    auto order = [&](uint64_t id) { return (district << 32) + id; };
    CHECK_EQ(heat.Score(Table::kNewOrderTable, order(7)), 0);
    CHECK_GT(heat.Score(Table::kNewOrderTable, order(8)), heat.Score(Table::kNewOrderTable, order(9)));
    const uint64_t line_base = (district * 10000000 + 8) * 15;
    CHECK_EQ(heat.Score(Table::kOrderLineTable, line_base + 15), heat.Score(Table::kOrderTable, order(8)));
    return 0;
}
