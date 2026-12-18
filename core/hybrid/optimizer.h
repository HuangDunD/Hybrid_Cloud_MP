#pragma once
#include <ostream>
#include "hybrid/cost_evaluator.h"

namespace hybrid {
// Owns one Fusion baseline and its sampled Fixed calibration. No execution hooks.
class Optimizer {
    const WorkloadIndex& baseline_;
public:
    static constexpr size_t kMaxCalibrationPages = 1024;
    static constexpr size_t kMaxCandidates = 8192;
    explicit Optimizer(const WorkloadIndex& baseline) : baseline_(baseline) {}
    FixedRules Candidates() const;
    FixedRules RandomPages(const FixedRules&, size_t limit, double fraction, uint64_t seed) const;
    FixedRules HotPages(const FixedRules& candidates, size_t limit) const;
    RuleSet Keys(const FixedRules&, uint64_t version, const std::string& protocol) const;
    FixCostTable Calibrate(const WorkloadIndex&, const FixedRules&, uint64_t rule_version,
                           const std::string& protocol, std::ostream& legacy,
                           std::ostream& access_report, std::ostream& commit_report,
                           bool calibration_home = false, uint64_t min_home_samples = 1) const;
    FixedRules Search(const FixedRules& candidates, const FixCostTable&, size_t limit, size_t group_size,
                      size_t beam_width, std::ostream& diagnostics) const;
};
} // namespace hybrid
