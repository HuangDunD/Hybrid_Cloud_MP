#pragma once
#include <ostream>
#include "hybrid/cost_evaluator.h"

namespace hybrid {
// Owns one Fusion baseline and its sampled Fixed calibration. No execution hooks.
class Optimizer {
    const WorkloadIndex& baseline_;
public:
    explicit Optimizer(const WorkloadIndex& baseline) : baseline_(baseline) {}
    FixedRules RandomPages(size_t limit, double fraction, uint64_t seed) const;
    RuleSet Keys(const FixedRules&, uint64_t version, const std::string& protocol) const;
    FixCostTable Calibrate(const WorkloadIndex&, const FixedRules&, uint64_t rule_version,
                           const std::string& protocol, std::ostream& diagnostics) const;
    FixedRules Search(const FixedRules& candidates, const FixCostTable&, size_t group_size,
                      size_t beam_width, std::ostream& diagnostics) const;
};
} // namespace hybrid
