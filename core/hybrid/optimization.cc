#include "hybrid/collection_rpc.h"
#include "hybrid/optimizer.h"
#include <brpc/controller.h>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include "hybrid/phase_stats.h"
#include <stdexcept>

namespace hybrid {
std::string CollectionCoordinatorImpl::Publish(const RuleSet& rules) {
    std::string error;
    for (size_t n = 0; n < nodes_.size(); ++n) {
        CollectionNode_Stub stub(nodes_[n].get());
        brpc::Controller controller; Ack reply;
        stub.InstallRules(&controller, &rules, &reply, nullptr);
        if (controller.Failed() || !reply.ok()) {
            if (!error.empty()) error += "; ";
            error += "node " + std::to_string(n) + ": " +
                (controller.Failed() ? controller.ErrorText() : reply.error());
        }
    }
    return error;
}

void CollectionCoordinatorImpl::Optimize(const OptimizeRequest& input, OptimizeReply& output) {
    const auto* request = &input;
    auto* reply = &output;
    std::unique_lock<bthread::Mutex> lock(control_, std::try_to_lock);
    if (!lock.owns_lock()) { reply->set_error("another collection or optimization is running"); return; }
    const auto search_pages = request->search_pages() ? request->search_pages() : request->candidate_pages();
    if (!request->baseline_seconds() || !request->calibration_seconds() || !request->evaluation_seconds() ||
        request->baseline_seconds() > 3600 || request->calibration_seconds() > 3600 || request->evaluation_seconds() > 3600 ||
        !std::isfinite(request->random_fraction()) || request->random_fraction() <= 0 || request->random_fraction() > 1 ||
        (request->calibration_home() && !request->min_home_samples()) ||
        !request->candidate_pages() || request->candidate_pages() > Optimizer::kMaxCalibrationPages ||
        search_pages > Optimizer::kMaxCandidates ||
        !request->group_size() || request->group_size() > 8 || !request->beam_width() || request->beam_width() > 64 ||
        (request->protocol() != "2pc" && request->protocol() != "2pc-cornus" && request->protocol() != "2pc-cornus-opt")) {
        reply->set_error("invalid collection duration, sampling/search budget or commit protocol"); return;
    }
    uint64_t version = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const auto directory = std::filesystem::absolute("hybrid_optimization_" + std::to_string(version));
    reply->set_directory(directory.string());
    RuleSet fusion; fusion.set_version(version); fusion.set_protocol(request->protocol());
    bool published = false;
    try {
        std::filesystem::create_directory(directory);
        std::ofstream parameters(directory / "request.json");
        parameters << "{\"baseline_seconds\":" << request->baseline_seconds()
            << ",\"calibration_seconds\":" << request->calibration_seconds()
            << ",\"evaluation_seconds\":" << request->evaluation_seconds()
            << ",\"random_fraction\":" << request->random_fraction() << ",\"seed\":" << request->seed()
            << ",\"calibration_hot_pages\":" << (request->calibration_hot_pages() ? "true" : "false")
            << ",\"calibration_home\":" << (request->calibration_home() ? "true" : "false")
            << ",\"min_home_samples\":" << request->min_home_samples()
            << ",\"search_pages\":" << search_pages
            << ",\"node_count\":" << nodes_.size()
            << ",\"candidate_pages\":" << request->candidate_pages() << ",\"group_size\":" << request->group_size()
            << ",\"beam_width\":" << request->beam_width() << ",\"protocol\":\"" << request->protocol() << "\"}\n";
        parameters.close();
        if (!parameters) throw std::runtime_error("cannot save optimization parameters");
        auto publish = [&](const RuleSet& rules, const std::string& phase) {
            if (workload_finished_) throw std::runtime_error("workload ended before optimization completed");
            // Include a lost-ACK publication in error cleanup.
            published = true;
            const auto error = Publish(rules);
            if (!error.empty()) throw std::runtime_error(error);
            std::ofstream out(directory / (phase + "_rules.tsv"));
            out << "version\ttable\tkey\ttarget\n";
            for (const auto& key : rules.keys())
                out << rules.version() << '\t' << key.table_id() << '\t' << key.key() << '\t' << key.target() << '\n';
            out.close();
            if (!out) throw std::runtime_error("cannot save published rules");
        };
        std::ofstream phases(directory / "phases.tsv");
        phases << "phase\trule_version\tseconds\tattempts\tcommits\taborts\tcommit_rate\tmean_execute_ms\tmean_commit_ms"
               << "\tsuccess_begin_us\tsuccess_execute_us\tsuccess_commit_us\tsuccess_total_us"
                  "\tabort_total_us\tabort_per_success_us\tsuccess_p50_us\tsuccess_p95_us\tsuccess_p99_us\n"
               << std::setprecision(12);
        auto collect = [&](const char* phase, uint32_t seconds, uint64_t rules) {
            CollectRequest input; input.set_seconds(seconds); input.set_rule_version(rules); CollectReply output;
            CollectWindow(nullptr, input, output, (directory / phase).string());
            if (!output.complete()) throw std::runtime_error(output.error());
            auto index = Snapshot();
            PhaseStats stats;
            uint64_t execute = 0, commit = 0;
            for (const auto& entry : index->Transactions()) {
                const auto& t = entry.record;
                if (t.rule_version() != rules) throw std::runtime_error("collection crossed transaction rule versions");
                stats.Add(t);
                execute += t.execute_ns(); commit += t.commit_ns();
            }
            const auto commits = stats.success.size();
            const auto attempts = index->Transactions().size();
            phases << phase << '\t' << rules << '\t' << seconds << '\t' << attempts << '\t' << commits
                << '\t' << attempts - commits << '\t' << double(commits) / seconds
                << '\t' << (attempts ? double(execute) / attempts / 1e6 : 0)
                << '\t' << (attempts ? double(commit) / attempts / 1e6 : 0);
            stats.Write(phases);
            phases << '\n';
            phases.flush();
            if (!phases) throw std::runtime_error("cannot save phase summary");
            return index;
        };
        publish(fusion, "baseline");
        auto baseline = collect("baseline", request->baseline_seconds(), version);
        Optimizer optimizer(*baseline);
        const auto candidates = optimizer.Candidates();
        const auto sampled = request->calibration_hot_pages()
            ? optimizer.HotPages(candidates, request->candidate_pages())
            : optimizer.RandomPages(candidates, request->candidate_pages(), request->random_fraction(), request->seed());
        const auto calibration_version = ++version;
        publish(optimizer.Keys(sampled, version, request->protocol()), "calibration");
        auto calibration = collect("calibration", request->calibration_seconds(), version);
        std::ofstream costs(directory / "calibrated_costs.tsv");
        std::ofstream access(directory / "cost_model_access.tsv"), commits(directory / "cost_model_commit.tsv");
        auto table = optimizer.Calibrate(*calibration, sampled, calibration_version, request->protocol(),
                                              costs, access, commits, request->calibration_home(), request->min_home_samples());
        if (!table.commit_ns.count({1, true})) reply->set_home_cost_source("missing");
        else if (table.home_from_calibration) reply->set_home_cost_source("calibration");
        else reply->set_home_cost_source(request->calibration_home() ? "baseline_fallback" : "baseline");
        access.close(); commits.close();
        if (!access || !commits) throw std::runtime_error("cannot save cost model tables");
        costs.close();
        std::ofstream search(directory / "search.tsv");
        const auto selected = optimizer.Search(candidates, table, search_pages, request->group_size(),
            request->beam_width(), search);
        search.close();
        if (!costs || !search) throw std::runtime_error("cannot save calibration/search diagnostics");
        const auto estimate = CostEvaluator(*baseline).EvaluateFixedPages(selected, table);
        if (!estimate.net_saved_ns) throw std::runtime_error("selected configuration lacks measured costs");
        publish(optimizer.Keys(selected, ++version, request->protocol()), "optimized");
        collect("optimized", request->evaluation_seconds(), version);
        reply->set_sampled_pages(sampled.size()); reply->set_selected_pages(selected.size());
        reply->set_rule_version(version); reply->set_estimated_saved_ns(*estimate.net_saved_ns);
        std::ofstream complete(directory / "complete"); complete << version << '\n'; complete.close();
        if (!complete) throw std::runtime_error("cannot save completion marker");
        reply->set_complete(true);
    } catch (const std::exception& e) {
        std::string error = e.what();
        // Restore Fusion for new transactions; already-running transactions retain
        // their immutable rules. No lock/permission state is rolled back here.
        if (published) {
            fusion.set_version(++version);
            const auto restore = Publish(fusion);
            if (!restore.empty()) error += "; Fusion restore incomplete: " + restore;
        }
        reply->set_error(error);
    }
}
} // namespace hybrid
