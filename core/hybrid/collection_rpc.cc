#include "hybrid/collection_rpc.h"
#include "hybrid/page_rules.h"
#include "dtx/benchmark_stats.h"
#include <cstdio>
#include "common.h"
#include "config.h"
#include <brpc/controller.h>
#include <brpc/closure_guard.h>
#include <bthread/bthread.h>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <type_traits>

namespace hybrid {
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
// Epoch totals for exactly the home attempts written to execution_parts.tsv.
// Start is zero, stop includes all admitted attempts, even those still running
// when admissions closed. Cursor retries do not emit duplicate stop lines.
static void LogPermissions(uint64_t epoch, const char* edge, const PermissionWindow& stats) {
    std::ostringstream line;
    line << "permission_window epoch=" << epoch << " edge=" << edge << " rows=" << stats.rows;
    stats.read.DumpPermissions(line, "read_");
    stats.write.DumpPermissions(line, "write_");
    std::fprintf(stdout, "%s\n", line.str().c_str());
}
#endif
// Boundary snapshots include the physical page work of delegated row calls.
// No per-access instrumentation or changes to collection payloads are needed.
static void LogWindowCounters(uint64_t epoch, const char* edge) {
    using namespace benchmark_stats;
    std::ostringstream line;
    line << "page_window epoch=" << epoch << " edge=" << edge
         << " attempts=" << runtime.attempts.load()
         << " row_rpc=" << remote_fetch[0].count.load() + remote_fetch[1].count.load();
    for (int i = 0; i < PagePathCount; ++i)
        line << ' ' << page_paths[i] << '=' << page_access[Execute][i].count.load();
    std::fprintf(stdout, "%s\n", line.str().c_str());
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    // Host-level snapshots include participant work. Keep these separate from
    // the coordinator's per-transaction intervals, especially for remote reads.
    std::ostringstream detail;
    detail << "execution_window epoch=" << epoch << " edge=" << edge;
    for (const auto& entry : mvcc_timings)
        detail << ' ' << entry.name << "_count=" << entry.row.count.load()
               << ' ' << entry.name << "_ns=" << entry.row.total_ns.load();
    for (int i = 0; i < PagePathCount; ++i) {
        const auto& stats = page_access[Execute][i];
        detail << ' ' << page_paths[i] << "_count=" << stats.count.load()
               << ' ' << page_paths[i] << "_ns=" << stats.total_ns.load()
               << ' ' << page_paths[i] << "_log_ns=" << stats.transfer_log_wait_ns.load();
    }
    std::fprintf(stdout, "%s\n", detail.str().c_str());
#endif
}

void CollectionNodeImpl::StartCollect(google::protobuf::RpcController*, const Window* request,
                                     Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    const auto id = request->hybrid_collect_epoch_id();
    const bool starting = !Local().Active();
    reply->set_ok(Local().Start(id, request->rule_version()));
    if (starting && reply->ok()) {
        benchmark_stats::BeginPhaseDiagnostics(request->phase());
        LogWindowCounters(id, "start");
    }
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    if (starting && reply->ok()) LogPermissions(id, "start", {});
#endif
    if (!reply->ok()) reply->set_error("previous collection still active or has unfinished transactions");
}
void CollectionNodeImpl::StopCollect(google::protobuf::RpcController*, const Window* request,
                                    Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    const auto id = request->hybrid_collect_epoch_id();
    const bool stopping = Local().Active() == id;
    if (!Local().Close(id)) { reply->set_error("unknown collection"); return; }
    if (stopping) LogWindowCounters(id, "stop");
    reply->set_ok(Local().Stop(id, costs_(id)));
}
void CollectionNodeImpl::ReadCollected(google::protobuf::RpcController*, const ReadRequest* request,
                                      ReadReply* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    Local().Read(*request, *reply);
    if (reply->done()) {
        const auto diagnostics = benchmark_stats::TakePhaseDiagnostics();
        if (!diagnostics.empty()) reply->set_phase_diagnostics(diagnostics);
    }
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    if (reply->done()) {
        const auto id = request->hybrid_collect_epoch_id();
        PermissionWindow stats;
        if (Local().TakePermissions(id, stats)) LogPermissions(id, "stop", stats);
    }
#endif
}
void CollectionNodeImpl::GetPageKeys(google::protobuf::RpcController*, const PageKeysRequest* request,
                                     PageKeysReply* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    if (!lookup_keys_) { reply->set_error("page index unavailable"); return; }
    if (request->pages_size() > kPageBatchSize) { reply->set_error("page batch too large"); return; }
    for (const auto& page : request->pages()) {
        const auto* keys = lookup_keys_(page.table_id(), page.page_id());
        if (!keys || keys->empty()) {
            reply->set_error("missing keys for table " + std::to_string(page.table_id()) +
                             " page " + std::to_string(page.page_id()));
            return;
        }
        auto* row = reply->add_pages();
        *row->mutable_page() = page;
        for (auto key : *keys) row->add_keys(key);
    }
}
void CollectionNodeImpl::InstallRules(google::protobuf::RpcController*, const RuleSet* request,
                                     Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    const auto error = install_ ? install_(*request) : "rule installation is unavailable";
    reply->set_ok(error.empty()); reply->set_error(error);
}

void CollectionNodeImpl::PhaseBoundary(google::protobuf::RpcController*,
                                       const PhaseBoundaryRequest* request,
                                       Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    if (!phase_boundary_) { reply->set_error("phase boundary callback is unavailable"); return; }
    const auto error = phase_boundary_(request->action());
    reply->set_ok(error.empty()); reply->set_error(error);
}

CollectionCoordinatorImpl::CollectionCoordinatorImpl(const std::vector<std::string>& hosts,
                                                     const std::vector<int>& ports) {
    std::ofstream files("page_cost_files.txt", std::ios::trunc);
    CHECK(files.good());
    for (size_t i = 0; i < hosts.size(); ++i) {
        auto channel = std::make_unique<brpc::Channel>();
        brpc::ChannelOptions options;
        SET_BRPC_RDMA_OPTION(options, use_rdma);
        options.timeout_ms = 10000; options.connect_timeout_ms = 1000;
        CHECK_EQ(channel->Init((hosts[i] + ":" + std::to_string(ports[i])).c_str(), &options), 0);
        nodes_.push_back(std::move(channel));
    }
}

std::shared_ptr<const WorkloadIndex> CollectionCoordinatorImpl::Snapshot() const {
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    return snapshot_;
}

std::string CollectionCoordinatorImpl::PhaseBoundary(PhaseBoundaryRequest::Action action) {
    for (size_t n = 0; n < nodes_.size(); ++n) {
        CollectionNode_Stub stub(nodes_[n].get());
        brpc::Controller controller; Ack reply;
        PhaseBoundaryRequest request; request.set_action(action);
        stub.PhaseBoundary(&controller, &request, &reply, nullptr);
        if (controller.Failed() || !reply.ok()) {
            return "node " + std::to_string(n) + ": " +
                (controller.Failed() ? controller.ErrorText() : reply.error());
        }
    }
    return {};
}

void CollectionCoordinatorImpl::Collect(google::protobuf::RpcController* controller,
        const CollectRequest* request, CollectReply* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::unique_lock<bthread::Mutex> lock(control_, std::try_to_lock);
    if (!lock.owns_lock()) { reply->set_error("another collection is running"); return; }
    if (workload_finished_) { reply->set_error("workload already finished"); return; }
    if (!request->seconds() || request->seconds() > 3600) {
        reply->set_error("seconds must be in [1, 3600]"); return;
    }
    CollectWindow(controller, *request, *reply);
}

void CollectionCoordinatorImpl::CollectWindow(google::protobuf::RpcController* controller,
        const CollectRequest& input, CollectReply& output, const std::string& output_directory,
        PhaseStats* stats, WorkloadIndex::Purpose purpose) {
    const auto* request = &input;
    auto* reply = &output;
    const auto id = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    auto index = std::make_shared<WorkloadIndex>(id, purpose);
    reply->set_hybrid_collect_epoch_id(id);
    Window window; window.set_hybrid_collect_epoch_id(id);
    window.set_rule_version(request->rule_version());
    window.set_phase(request->phase());
    const std::string directory = output_directory.empty()
        ? "hybrid_collection_" + std::to_string(id) : output_directory;
    std::error_code error;
    std::filesystem::create_directory(directory, error);
    if (error) { reply->set_error(error.message()); return; }
    reply->set_directory(std::filesystem::absolute(directory).string());
    std::ostringstream name;
    name << "page_cost_" << std::setw(3) << std::setfill('0') << ++window_number_;
    if (!output_directory.empty()) name << '_' << std::filesystem::path(directory).filename().string();
    const auto page_file = std::filesystem::absolute(directory) / (name.str() + ".tsv");
    const auto pending = page_file.string() + ".tmp";
    std::ofstream tx(directory + "/transactions.tsv"), access(directory + "/accesses.tsv"),
        costs(pending),
        status(directory + "/nodes.tsv");
    std::ofstream parts;
    if (!tx || !access || !costs || !status) { reply->set_error("cannot create collection files"); return; }
    tx << "hybrid_collect_epoch_id\thome\ttxn\tmode\tprotocol\tcommitted\tcomplete\texecute_ns\tcommit_ns\tabort_ns\ttotal_ns\twriters\trule_version\tbegin_ns\tend_to_end_ns\n";
    access << "hybrid_collect_epoch_id\thome\ttxn\ttable\tkey\tpage\texecutor\treads\twrites\tchanged\n";
    status << "hybrid_collect_epoch_id\tnode\tstart_ns\tstop_ns\tpending\tdone\n";
    auto command = [&](size_t node, bool start) {
        CollectionNode_Stub stub(nodes_[node].get());
        brpc::Controller cntl; Ack ack;
        if (start) stub.StartCollect(&cntl, &window, &ack, nullptr);
        else stub.StopCollect(&cntl, &window, &ack, nullptr);
        if (cntl.Failed() || !ack.ok()) {
            reply->set_error("node " + std::to_string(node) + ": " +
                (cntl.Failed() ? cntl.ErrorText() : ack.error()));
            return false;
        }
        return true;
    };
    size_t started = 0;
    for (; started < nodes_.size(); ++started) {
        if (!command(started, true)) {
            const auto failure = reply->error();
            // Include the failing node: its Start may have succeeded before the reply was lost.
            for (size_t n = 0; n <= started; ++n) command(n, false);
            reply->set_error(failure);
            return;
        }
    }
    const auto until = NowNs() + uint64_t(request->seconds()) * 1000000000;
    while (NowNs() < until && !workload_finished_ && !(controller && controller->IsCanceled()))
        bthread_usleep(100000);
    bool stopped = true;
    for (size_t n = 0; n < nodes_.size(); ++n) if (!command(n, false)) stopped = false;
    if (!stopped) return;
    // Standalone collection may cover a short benchmark up to its finish barrier.
    // Hybrid optimization requires full windows for its cost comparisons.
    const bool require_full_window = !output_directory.empty();
    if ((require_full_window && workload_finished_) || (controller && controller->IsCanceled())) {
        reply->set_error("workload ended or collection canceled before the window completed"); return;
    }

    std::vector<ReadRequest> cursors(nodes_.size());
    std::vector<bool> finished(nodes_.size(), false);
    std::vector<std::string> phase_diagnostics(nodes_.size());
    size_t remaining = nodes_.size();
    bool incomplete_transaction = false;
    for (auto& cursor : cursors) {
        cursor.set_hybrid_collect_epoch_id(id);
        cursor.set_accept_templates(true);
    }
    while (remaining) {
        bool progress = false;
        for (size_t n = 0; n < nodes_.size(); ++n) {
            if (finished[n]) continue;
            CollectionNode_Stub stub(nodes_[n].get());
            brpc::Controller cntl; ReadReply rows;
            stub.ReadCollected(&cntl, &cursors[n], &rows, nullptr);
            if (cntl.Failed() || !rows.ok()) {
                reply->set_error("node " + std::to_string(n) + ": " +
                    (cntl.Failed() ? cntl.ErrorText() : rows.error()));
                return;
            }
            for (auto& t : *rows.mutable_transactions()) {
                incomplete_transaction |= !t.complete();
                if (t.execution_parts_size()) {
                    using E = benchmark_stats::ExecutionTiming;
                    if (t.execution_parts_size() != E::diagnostic_count) {
                        reply->set_error("unexpected execution breakdown"); return;
                    }
                    if (!parts.is_open()) {
                        parts.open(directory + "/execution_parts.tsv");
                        if (!parts) { reply->set_error("cannot open execution breakdown"); return; }
                        parts << "home\ttxn\texecute_ns";
                        for (size_t i = 0; i < E::Count; ++i) {
                            const char* name = i == E::Acquire ? "write_acquire" :
                                i == E::LocalRecord ? "read_acquire" : E::names[i];
                            parts << '\t' << name << "_ns";
                        }
                        parts << "\trule_lookup_ns";
                        for (const char* side : {"read_", "write_"})
                            for (auto name : benchmark_stats::FetchBreakdown::names)
                                parts << '\t' << side << name;
                        parts << '\n';
                    }
                    parts << t.home() << '\t' << t.transaction_id() << '\t' << t.execute_ns();
                    // Free the diagnostic payload here instead of retaining it in
                    // the workload index through both search and evaluation.
                    std::decay_t<decltype(t.execution_parts())> counters;
                    counters.Swap(t.mutable_execution_parts());
                    for (auto value : counters) parts << '\t' << value;
                    parts << '\n';
                }
                tx << id << '\t' << t.home() << '\t' << t.transaction_id() << '\t' << t.system_mode()
                   << '\t' << t.protocol() << '\t' << t.committed() << '\t' << t.complete()
                   << '\t' << t.execute_ns() << '\t' << t.commit_ns() << '\t' << t.abort_ns() << '\t' << t.total_ns() << '\t';
                for (int i = 0; i < t.writers_size(); ++i) tx << (i ? "," : "") << t.writers(i);
                tx << '\t' << t.rule_version() << '\t' << t.begin_ns() << '\t' << t.end_to_end_ns() << '\n';
                if (stats) {
                    if (t.rule_version() != request->rule_version())
                        throw std::runtime_error("collection crossed transaction rule versions");
                    stats->Add(t); // raw durations, including repeated templates and failures
                }
                const auto txn = t.transaction_id();
                const Transaction* pattern;
                try {
                    pattern = &index->AppendTransaction(n, t);
                } catch (const std::runtime_error& e) {
                    reply->set_error(e.what());
                    return;
                }
                for (const auto& a : pattern->accesses()) access << id << '\t' << pattern->home() << '\t' << txn
                    << '\t' << a.table_id() << '\t' << a.key() << '\t' << a.page_id() << '\t' << a.executor()
                    << '\t' << a.reads() << '\t' << a.writes() << '\t' << a.changed() << '\n';
            }
            index->AppendCosts(n, rows);
            progress |= rows.transactions_size() || rows.costs_size();
            cursors[n].set_transaction_cursor(rows.transaction_cursor());
            cursors[n].set_cost_cursor(rows.cost_cursor());
            status << id << '\t' << n << '\t' << rows.start_ns() << '\t' << rows.stop_ns()
                   << '\t' << rows.pending_transactions() << '\t' << rows.done() << '\n';
            if (rows.done()) {
                phase_diagnostics[n] = rows.phase_diagnostics();
                finished[n] = true; --remaining;
            }
        }
        if ((require_full_window && workload_finished_) || (controller && controller->IsCanceled())) {
            reply->set_error("workload ended or collection read canceled; partial output retained"); return;
        }
        if (!progress && remaining) bthread_usleep(200000);
    }
    const auto template_count = index->Transactions().size();
    index->Seal();
    if (!index->WritePageCostReport(costs)) { reply->set_error("cannot export page cost report"); return; }
    tx.close(); access.close(); costs.close(); status.close();
    if (parts.is_open()) {
        parts.close();
        if (!parts) { reply->set_error("execution breakdown write failed"); return; }
    }
    if (!tx || !access || !costs || !status) { reply->set_error("collection output write failed"); return; }
    std::ofstream diagnostics_file(directory + "/phase_diagnostics.tsv");
    diagnostics_file << "node\tmetric\tvalue\n";
    for (size_t n = 0; n < phase_diagnostics.size(); ++n) {
        std::istringstream lines(phase_diagnostics[n]);
        std::string line;
        while (std::getline(lines, line)) {
            const auto equal = line.find('=');
            if (equal == std::string::npos || equal == 0) continue;
            diagnostics_file << n << '\t' << line.substr(0, equal) << '\t'
                             << line.substr(equal + 1) << '\n';
        }
    }
    diagnostics_file.close();
    if (!diagnostics_file) { reply->set_error("phase diagnostics write failed"); return; }
    if (incomplete_transaction) { reply->set_error("an observed transaction was discarded without a terminal result"); return; }
    std::filesystem::rename(pending, page_file, error);
    if (error) { reply->set_error(error.message()); return; }
    // Keep the existing Collect RPC directory readable by earlier tools.
    std::filesystem::create_symlink(page_file.filename(), directory + "/page_costs.tsv", error);
    if (error) { reply->set_error(error.message()); return; }
    std::ofstream files("page_cost_files.txt", std::ios::app);
    files << page_file.string() << '\n';
    files.close();
    if (!files) { reply->set_error("cannot register completed page-cost output"); return; }
    std::ofstream manifest(directory + "/complete");
    manifest << id << '\n'; manifest.close();
    reply->set_complete(bool(manifest));
    if (reply->complete()) {
        {
            std::lock_guard<std::mutex> lock(snapshot_mutex_);
            snapshot_ = index;
        }
        LOG(INFO) << "Hybrid workload index: epoch=" << id
                  << " transactions=" << index->Attempts() << " templates=" << template_count
                  << " pages=" << index->Pages().size()
                  << " transaction_pages=" << index->TransactionPageCount()
                  << " unresolved_accesses=" << index->UnresolvedAccessCount();
    }
}
} // namespace hybrid
