#include "hybrid/collection_rpc.h"
#include "hybrid/group_calibration.h"
#include "hybrid/optimizer.h"
#include "hybrid/page_rules.h"
#include <brpc/controller.h>
#include <chrono>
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
    const auto group_percent = request->calibration_group_percent() ?
        request->calibration_group_percent() : kDefaultCalibrationGroupPercent;
    if (!request->baseline_seconds() || !request->calibration_seconds() ||
        (!request->train_only() && !request->evaluation_seconds()) ||
        request->baseline_seconds() > 3600 || request->calibration_seconds() > 3600 || request->evaluation_seconds() > 3600 ||
        !std::isfinite(request->random_fraction()) || request->random_fraction() <= 0 || request->random_fraction() > 1 ||
        request->feedback_seconds() > 3600 || (request->feedback_seconds() && !request->feedback_min_samples()) ||
        !std::isfinite(request->min_page_gain_us()) || request->min_page_gain_us() < 0 ||
        (request->calibration_home() && !request->min_home_samples()) ||
        group_percent > 100 || (request->calibration_group_percent() && !request->calibration_grouped_pages()) ||
        !request->candidate_pages() || request->candidate_pages() > Optimizer::kMaxCalibrationPages ||
        search_pages > Optimizer::kMaxCandidates ||
        !request->group_size() || request->group_size() > 8 || !request->beam_width() || request->beam_width() > 64 ||
        (request->protocol() != "2pc" && request->protocol() != "2pc-cornus" && request->protocol() != "2pc-cornus-opt")) {
        reply->set_error("invalid collection duration, sampling/search budget or commit protocol"); return;
    }
    using Clock = std::chrono::steady_clock;
    const auto training_start = Clock::now();
    uint64_t version = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const auto directory = std::filesystem::absolute("hybrid_optimization_" + std::to_string(version));
    reply->set_directory(directory.string());
    RuleSet fusion; fusion.set_version(version); fusion.set_protocol(request->protocol());
    bool published = false;
    bool admissions_paused = false;
    try {
        std::filesystem::create_directory(directory);
        std::ofstream parameters(directory / "request.json");
        parameters << "{\"baseline_seconds\":" << request->baseline_seconds()
            << ",\"train_only\":" << (request->train_only() ? "true" : "false")
            << ",\"calibration_seconds\":" << request->calibration_seconds()
            << ",\"feedback_seconds\":" << request->feedback_seconds()
            << ",\"feedback_min_samples\":" << request->feedback_min_samples()
            << ",\"evaluation_seconds\":" << request->evaluation_seconds()
            << ",\"random_fraction\":" << request->random_fraction() << ",\"seed\":" << request->seed()
            << ",\"calibration_hot_pages\":" << (request->calibration_hot_pages() ? "true" : "false")
            << ",\"calibration_grouped_pages\":" << (request->calibration_grouped_pages() ? "true" : "false")
            << ",\"calibration_group_percent\":" << (request->calibration_grouped_pages() ? group_percent : 0)
            << ",\"calibration_home\":" << (request->calibration_home() ? "true" : "false")
            << ",\"exclude_storage_fetch\":" << (request->exclude_storage_fetch() ? "true" : "false")
            << ",\"fix_all_page_keys\":" << (request->fix_all_page_keys() ? "true" : "false")
            << ",\"validate_fusion\":" << (request->validate_fusion() ? "true" : "false")
            << ",\"min_home_samples\":" << request->min_home_samples()
            << ",\"search_pages\":" << search_pages
            << ",\"node_count\":" << nodes_.size()
            << ",\"candidate_pages\":" << request->candidate_pages() << ",\"group_size\":" << request->group_size()
            << ",\"beam_width\":" << request->beam_width()
            << ",\"min_page_gain_us\":" << request->min_page_gain_us()
            << ",\"protocol\":\"" << request->protocol() << "\"}\n";
        parameters.close();
        if (!parameters) throw std::runtime_error("cannot save optimization parameters");
        auto save_rules = [&](const RuleSet& rules, const std::string& phase) {
            std::ofstream out(directory / (phase + "_rules.tsv"));
            out << "version\ttable\tkey\ttarget\n";
            for (const auto& key : rules.keys())
                out << rules.version() << '\t' << key.table_id() << '\t' << key.key() << '\t' << key.target() << '\n';
            out.close();
            if (!out) throw std::runtime_error("cannot save Hybrid rules");
            if (phase == "optimized") reply->set_selected_keys(rules.keys_size());
        };
        auto publish = [&](const RuleSet& rules, const std::string& phase) {
            if (workload_finished_) throw std::runtime_error("workload ended before optimization completed");
            // Include a lost-ACK publication in error cleanup.
            published = true;
            const auto error = Publish(rules);
            if (!error.empty()) throw std::runtime_error(error);
            save_rules(rules, phase);
        };
        std::ofstream phases(directory / "phases.tsv");
        phases << "phase\trule_version\tseconds\tattempts\tcommits\taborts\tcommit_rate\tmean_execute_ms\tmean_commit_ms"
               << "\tsuccess_begin_us\tsuccess_execute_us\tsuccess_commit_us\tsuccess_total_us"
                  "\tabort_total_us\tabort_per_success_us\tsuccess_p50_us\tsuccess_p95_us\tsuccess_p99_us\n"
               << std::setprecision(12);
        auto collect = [&](const char* phase, uint32_t seconds, uint64_t rules) {
            CollectRequest input;
            input.set_seconds(seconds);
            input.set_rule_version(rules);
            input.set_phase(phase);
            CollectReply output;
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
        Optimizer optimizer(*baseline, request->exclude_storage_fetch());
        // Every compute node prefetched the same static index. Resolve at node
        // zero once so every node and the TSV receive identical key rules.
        auto lookup = [&](const PageKeysRequest& batch, PageKeysReply& result) {
            CollectionNode_Stub stub(nodes_.at(0).get());
            brpc::Controller controller;
            stub.GetPageKeys(&controller, &batch, &result, nullptr);
            if (controller.Failed())
                throw std::runtime_error("Hybrid page lookup at node 0: " + controller.ErrorText());
        };
        auto rules_for = [&](const FixedRules& pages, uint64_t rule_version) {
            return request->fix_all_page_keys()
                ? FullPageRules(*baseline, pages, rule_version, request->protocol(), lookup)
                : optimizer.Keys(pages, rule_version, request->protocol());
        };
        const auto candidates = optimizer.Candidates();
        const auto sampling_start = Clock::now();
        FixedRules sampled;
        if (request->calibration_grouped_pages())
            sampled = GroupCalibrationPages(*baseline, candidates, request->candidate_pages(), group_percent);
        else if (request->calibration_hot_pages())
            sampled = optimizer.HotPages(candidates, request->candidate_pages());
        else
            sampled = optimizer.RandomPages(candidates, request->candidate_pages(), request->random_fraction(), request->seed());
        const auto sampling_end = Clock::now();
        const auto calibration_version = ++version;
        publish(rules_for(sampled, version), "calibration");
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
        if (!costs) throw std::runtime_error("cannot save calibration diagnostics");
        const bool feedback = request->feedback_seconds() != 0;
        std::optional<Optimizer::FusionWindow> check;
        if (request->validate_fusion()) check.emplace(Optimizer::FusionWindow{*calibration, sampled});
        else calibration.reset();
        auto search = [&](const char* filename, double& seconds) {
            std::ofstream out(directory / filename);
            const auto start = Clock::now();
            auto plan = optimizer.SearchPlan(candidates, table, search_pages, request->group_size(),
                request->beam_width(), out, check ? &*check : nullptr, request->min_page_gain_us());
            seconds = std::chrono::duration<double>(Clock::now() - start).count();
            out.close();
            if (!out) throw std::runtime_error("cannot save search diagnostics");
            return plan;
        };
        auto evaluate = [&](const Optimizer::Plan& plan, const char* phase, uint32_t seconds) {
            admissions_paused = true; // Resume every node even if only a subset acknowledged.
            for (auto action : {PhaseBoundaryRequest::PAUSE_ADMISSIONS, PhaseBoundaryRequest::WAIT_IDLE,
                                PhaseBoundaryRequest::ISOLATE_STORAGE}) {
                const auto error = PhaseBoundary(action);
                if (!error.empty()) throw std::runtime_error(error);
            }
            publish(rules_for(plan.rules, ++version), phase);
            const auto error = PhaseBoundary(PhaseBoundaryRequest::RESUME_ADMISSIONS);
            if (!error.empty()) throw std::runtime_error(error);
            admissions_paused = false;
            return collect(phase, seconds, version);
        };
        double first = 0, second = 0, feedback_elapsed = 0;
        auto plan = search(feedback ? "initial_search.tsv" : "search.tsv", first);
        if (feedback) {
            const auto start = Clock::now();
            auto pilot = evaluate(plan, "feedback", request->feedback_seconds());
            std::ofstream prices(directory / "feedback_costs.tsv");
            std::ofstream visits(directory / "feedback_access.tsv"), paths(directory / "feedback_commit.tsv");
            table = optimizer.Calibrate(*pilot, plan.rules, version, request->protocol(), prices, visits, paths,
                                        false, 1, &table, request->feedback_min_samples());
            prices.close(); visits.close(); paths.close();
            if (!prices || !visits || !paths) throw std::runtime_error("cannot save feedback costs");
            if (table.home_from_feedback) reply->set_home_cost_source("feedback");
            plan = search("search.tsv", second);
            feedback_elapsed = std::chrono::duration<double>(Clock::now() - start).count();
        }
        check.reset();
        calibration.reset();
        std::ofstream timing(directory / "optimization_timing.tsv");
        timing << "sampling_seconds\tsearch_seconds\tfirst_search_seconds\tsecond_search_seconds\tfeedback_elapsed_seconds\n"
               << std::setprecision(12)
               << std::chrono::duration<double>(sampling_end - sampling_start).count() << '\t'
               << first + second << '\t' << first << '\t' << second << '\t' << feedback_elapsed << '\n';
        timing.close();
        if (!timing) throw std::runtime_error("cannot save optimization timing");
        if (request->train_only()) {
            save_rules(rules_for(plan.rules, ++version), "optimized");
            std::ofstream pages(directory / "optimized_pages.tsv");
            pages << "table\tpage\ttarget\n";
            for (const auto& [page, target] : plan.rules)
                pages << page.first << '\t' << page.second << '\t' << target << '\n';
            pages.close();
            if (!pages) throw std::runtime_error("cannot save Hybrid pages");
            if (workload_finished_) throw std::runtime_error("workload ended before training completed");
            reply->set_training_seconds(std::chrono::duration<double>(Clock::now() - training_start).count());
        } else {
            evaluate(plan, "optimized", request->evaluation_seconds());
        }
        reply->set_sampled_pages(sampled.size()); reply->set_selected_pages(plan.rules.size());
        reply->set_rule_version(version); reply->set_estimated_saved_ns(plan.estimated_saved_ns);
        std::ofstream complete(directory / "complete"); complete << version << '\n'; complete.close();
        if (!complete) throw std::runtime_error("cannot save completion marker");
        reply->set_complete(true);
    } catch (const std::exception& e) {
        std::string error = e.what();
        if (admissions_paused) {
            const auto resume_error = PhaseBoundary(PhaseBoundaryRequest::RESUME_ADMISSIONS);
            if (!resume_error.empty()) error += "; resume admissions: " + resume_error;
        }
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
