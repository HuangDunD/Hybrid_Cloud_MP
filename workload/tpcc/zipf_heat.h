#pragma once

#include <cmath>
#include <queue>
#include <tuple>
#include "tpcc/partition.h"
#include "tpcc/zipf.h"

namespace tpcc {
// Static heat of the Zipf inputs that address a loaded row. Sequential inserts
// and scans do not turn the generated order ID or line number into a Zipf draw.
class RowHeat {
public:
    RowHeat(const WarehouseDomain& warehouses, tpcc_partition::Dimensions scale,
            double theta, double locality, double write_rate)
        : warehouses_(warehouses), scale_(scale), theta_(theta), locality_(locality),
          mix_(static_cast<int>(100 * write_rate)),
          delivered_(static_cast<uint64_t>(scale.customers * tpcc_partition::delivered_order_fraction)) {
        const auto count = std::max<uint64_t>({warehouses.count(), scale.districts, scale.customers});
        sums_.resize(count + 1);
        for (size_t i = 1; i <= count; ++i) sums_[i] = sums_[i - 1] + Weight(i);
    }

    double Score(TPCCTableType table, uint64_t key) const {
        if (table == TPCCTableType::kItemTable) return Weight(key);
        if (table == TPCCTableType::kWarehouseTable) return WarehouseJoint(key, 1);
        if (table == TPCCTableType::kStockTable) {
            return WarehouseJoint((key - 1) / scale_.stocks, (key - 1) % scale_.stocks + 1);
        }
        const uint64_t id = key & 0xffffffffULL;
        const uint64_t district = key >> 32;
        switch (table) {
        case TPCCTableType::kDistrictTable: return DistrictJoint(key, 1);
        case TPCCTableType::kCustomerTable:
        case TPCCTableType::kCustomerIndexTable: return DistrictJoint(district, id);
        case TPCCTableType::kOrderIndexTable:
            // NewOrder chooses the customer; its new order ID comes from the district counter.
            return CustomerJoint(district);
        case TPCCTableType::kHistoryTable: {
            const uint64_t paying = key & ((1u << 20) - 1);
            const uint64_t customer = key >> 20;
            const uint64_t receiving = (customer - 1) / scale_.customers;
            if (receiving == paying) return (warehouses_.count() == 1 ? 1 : locality_) * CustomerJoint(customer);
            // In a remote Payment the other owner, warehouse and district are drawn independently.
            const uint64_t pw = (paying - 1) / scale_.districts;
            const uint64_t cw = (receiving - 1) / scale_.districts;
            if (warehouses_.owners() == 1) {
                if (pw == cw) return 0;
                return (1 - locality_) * DistrictJoint(paying, 1) / sums_[scale_.districts] *
                       CustomerJoint(customer) / (1 - WarehouseJoint(pw, 1));
            }
            if (warehouses_.owner(pw) == warehouses_.owner(cw)) return 0;
            return (1 - locality_) * DistrictJoint(paying, 1) / sums_[scale_.districts] *
                   CustomerJoint(customer) / (warehouses_.owners() - 1);
        }
        case TPCCTableType::kNewOrderTable: return DeliveryHeat(district, id);
        case TPCCTableType::kOrderTable: return OrderHeat(district, id);
        case TPCCTableType::kOrderLineTable: {
            const auto order = (key - 1) / 15;
            return OrderHeat(order / 10000000, order % 10000000);
        }
        default: throw std::invalid_argument("unknown TPCC table for Zipf heat");
        }
    }

private:
    double Weight(double product) const { return std::pow(product, -theta_); }
    double WarehouseJoint(uint64_t w, uint64_t factor) const {
        return Weight(static_cast<double>(warehouses_.rank(w)) * factor) /
               sums_[warehouses_.size(warehouses_.owner(w))];
    }
    double DistrictJoint(uint64_t district, uint64_t factor) const {
        const auto d = (district - 1) % scale_.districts + 1;
        return WarehouseJoint((district - 1) / scale_.districts, d * factor);
    }
    double CustomerJoint(uint64_t customer) const {
        return DistrictJoint((customer - 1) / scale_.customers, (customer - 1) % scale_.customers + 1);
    }
    double DeliveryHeat(uint64_t district, uint64_t order) const {
        if (order <= delivered_ || order > scale_.customers) return 0;
        // Delivery visits every district and draws within the undelivered suffix.
        return WarehouseJoint((district - 1) / scale_.districts, order - delivered_) /
               sums_[scale_.customers - delivered_];
    }
    double OrderHeat(uint64_t district, uint64_t order) const {
        if (order == 0 || order > scale_.customers) return 0;
        return mix_.order_status * DistrictJoint(district, order) /
                   (sums_[scale_.districts] * sums_[scale_.customers]) +
               mix_.delivery * DeliveryHeat(district, order);
    }

    const WarehouseDomain& warehouses_;
    tpcc_partition::Dimensions scale_;
    double theta_, locality_;
    tpcc_partition::OrderReadMix mix_;
    uint64_t delivered_;
    std::vector<double> sums_;
};

template<class Lookup, class Set>
void AddHottestRows(const RowHeat& heat, TPCCTableType table, const std::vector<uint64_t>& keys,
                    size_t limit, Lookup business_key, Set& hot) {
    if (keys.size() <= limit) {
        hot.insert(keys.begin(), keys.end());
        return;
    }
    if (!limit) return;
    // Equal heat is resolved by the logical key, including for opaque legacy index IDs.
    using Entry = std::tuple<double, uint64_t, uint64_t>;
    std::priority_queue<Entry> best;
    for (auto key : keys) {
        const auto logical = business_key(key);
        Entry entry{-heat.Score(table, logical), logical, key};
        if (best.size() == limit) {
            if (entry >= best.top()) continue;
            best.pop();
        }
        best.push(entry);
    }
    while (!best.empty()) {
        hot.insert(std::get<2>(best.top()));
        best.pop();
    }
}
}  // namespace tpcc
