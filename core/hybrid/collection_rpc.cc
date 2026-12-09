#include "hybrid/collection_rpc.h"
#include "common.h"
#include "config.h"
#include <brpc/controller.h>
#include <brpc/closure_guard.h>
#include <bthread/bthread.h>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <sstream>

namespace hybrid {
void CollectionNodeImpl::StartCollect(google::protobuf::RpcController*, const Window* request,
                                     Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    reply->set_ok(Local().Start(request->hybrid_collect_epoch_id(), request->rule_version()));
    if (!reply->ok()) reply->set_error("previous collection still active or has unfinished transactions");
}
void CollectionNodeImpl::StopCollect(google::protobuf::RpcController*, const Window* request,
                                    Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    const auto id = request->hybrid_collect_epoch_id();
    if (!Local().Close(id)) { reply->set_error("unknown collection"); return; }
    reply->set_ok(Local().Stop(id, costs_(id)));
}
void CollectionNodeImpl::ReadCollected(google::protobuf::RpcController*, const ReadRequest* request,
                                      ReadReply* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    Local().Read(*request, *reply);
}
void CollectionNodeImpl::InstallRules(google::protobuf::RpcController*, const RuleSet* request,
                                     Ack* reply, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(control_);
    const auto error = install_ ? install_(*request) : "rule installation is unavailable";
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
        const CollectRequest& input, CollectReply& output, const std::string& output_directory) {
    const auto* request = &input;
    auto* reply = &output;
    const auto id = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    auto index = std::make_shared<WorkloadIndex>(id);
    reply->set_hybrid_collect_epoch_id(id);
    Window window; window.set_hybrid_collect_epoch_id(id);
    window.set_rule_version(request->rule_version());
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
    if (!tx || !access || !costs || !status) { reply->set_error("cannot create collection files"); return; }
    tx << "hybrid_collect_epoch_id\thome\ttxn\tmode\tprotocol\tcommitted\tcomplete\texecute_ns\tcommit_ns\tabort_ns\ttotal_ns\twriters\trule_version\n";
    access << "hybrid_collect_epoch_id\thome\ttxn\ttable\tkey\tpage\texecutor\treads\twrites\tchanged\n";
    costs << "hybrid_collect_epoch_id\tnode\ttable\tpage\toperation\tcount\ttotal_ns\tlog_wait_ns\tus_per_call\tlocal_lock_ns\tlog_wait_count\twindow_ns\n";
    costs << std::setprecision(12);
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
    size_t remaining = nodes_.size();
    bool incomplete_transaction = false;
    for (auto& cursor : cursors) cursor.set_hybrid_collect_epoch_id(id);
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
            for (const auto& t : rows.transactions()) {
                incomplete_transaction |= !t.complete();
                tx << id << '\t' << t.home() << '\t' << t.transaction_id() << '\t' << t.system_mode()
                   << '\t' << t.protocol() << '\t' << t.committed() << '\t' << t.complete()
                   << '\t' << t.execute_ns() << '\t' << t.commit_ns() << '\t' << t.abort_ns() << '\t' << t.total_ns() << '\t';
                for (int i = 0; i < t.writers_size(); ++i) tx << (i ? "," : "") << t.writers(i);
                tx << '\t' << t.rule_version() << '\n';
                for (const auto& a : t.accesses()) access << id << '\t' << t.home() << '\t' << t.transaction_id()
                    << '\t' << a.table_id() << '\t' << a.key() << '\t' << a.page_id() << '\t' << a.executor()
                    << '\t' << a.reads() << '\t' << a.writes() << '\t' << a.changed() << '\n';
            }
            for (const auto& c : rows.costs()) costs << id << '\t' << n << '\t' << c.table_id() << '\t' << c.page_id()
                << '\t' << c.operation() << '\t' << c.count() << '\t' << c.total_ns() << '\t' << c.log_wait_ns()
                << '\t' << (c.count() ? double(c.total_ns()) / c.count() / 1000 : 0)
                << '\t' << c.local_lock_ns() << '\t' << c.log_wait_count()
                << '\t' << rows.stop_ns() - rows.start_ns() << '\n';
            index->Append(n, rows);
            progress |= rows.transactions_size() || rows.costs_size();
            cursors[n].set_transaction_cursor(rows.transaction_cursor());
            cursors[n].set_cost_cursor(rows.cost_cursor());
            status << id << '\t' << n << '\t' << rows.start_ns() << '\t' << rows.stop_ns()
                   << '\t' << rows.pending_transactions() << '\t' << rows.done() << '\n';
            if (rows.done()) { finished[n] = true; --remaining; }
        }
        if ((require_full_window && workload_finished_) || (controller && controller->IsCanceled())) {
            reply->set_error("workload ended or collection read canceled; partial output retained"); return;
        }
        if (!progress && remaining) bthread_usleep(200000);
    }
    tx.close(); access.close(); costs.close(); status.close();
    if (!tx || !access || !costs || !status) { reply->set_error("collection output write failed"); return; }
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
                  << " transactions=" << index->Transactions().size()
                  << " pages=" << index->Pages().size()
                  << " transaction_pages=" << index->TransactionPageCount()
                  << " unresolved_accesses=" << index->UnresolvedAccessCount();
    }
}
} // namespace hybrid
