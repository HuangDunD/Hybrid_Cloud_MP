#pragma once
#include <ostream>
#include "hybrid/cost_evaluator.h"

namespace hybrid {
// Owns one Fusion baseline and its sampled Fixed calibration. No execution hooks.
class Optimizer {
    const WorkloadIndex& baseline_;
    const bool exclude_storage_fetch_;
public:
    struct FusionWindow {
        const WorkloadIndex& calibration;
        const FixedRules& sampled;
    };
    struct Plan {
        FixedRules rules;
        double estimated_saved_ns;
    };
    static constexpr size_t kMaxCalibrationPages = 8192;
    static constexpr size_t kMaxCandidates = 8192;
    explicit Optimizer(const WorkloadIndex& baseline, bool exclude_storage_fetch = true)
        : baseline_(baseline), exclude_storage_fetch_(exclude_storage_fetch) {}
    FixedRules Candidates() const;
    FixedRules RandomPages(const FixedRules&, size_t limit, double fraction, uint64_t seed) const;
    FixedRules HotPages(const FixedRules& candidates, size_t limit) const;
    RuleSet Keys(const FixedRules&, uint64_t version, const std::string& protocol) const;
    FixCostTable Calibrate(const WorkloadIndex&, const FixedRules&, uint64_t rule_version,
                           const std::string& protocol, std::ostream& legacy,
                           std::ostream& access_report, std::ostream& commit_report,
                           bool calibration_home = false, uint64_t min_home_samples = 1,
                           const FixCostTable* previous = nullptr, uint32_t feedback_min_samples = 100) const;
    Plan SearchPlan(const FixedRules& candidates, const FixCostTable&, size_t limit, size_t group_size,
                    size_t beam_width, std::ostream& diagnostics, const FusionWindow* check = nullptr,
                    double min_page_gain_us = 0) const;
    FixedRules Search(const FixedRules& candidates, const FixCostTable& costs, size_t limit, size_t group_size,
                      size_t beam_width, std::ostream& diagnostics) const {
        return SearchPlan(candidates, costs, limit, group_size, beam_width, diagnostics).rules;
    }
};
} // namespace hybrid
