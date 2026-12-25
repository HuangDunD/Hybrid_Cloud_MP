#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <vector>
#include <brpc/channel.h>
#include <bthread/mutex.h>
#include "hybrid/collection.h"
#include "hybrid/phase_stats.h"
#include "hybrid/workload_index.h"

namespace hybrid {
class CollectionNodeImpl : public CollectionNode {
    using LookupKeys = std::function<const std::vector<uint64_t>*(int, int)>;
    std::mutex control_;
    std::function<std::vector<PageCost>(uint64_t)> costs_;
    std::function<std::string(const RuleSet&)> install_;
    LookupKeys lookup_keys_;
    std::function<std::string(PhaseBoundaryRequest::Action)> phase_boundary_;
public:
    explicit CollectionNodeImpl(std::function<std::vector<PageCost>(uint64_t)> costs,
                                std::function<std::string(const RuleSet&)> install = {},
                                LookupKeys lookup_keys = {},
                                std::function<std::string(PhaseBoundaryRequest::Action)> phase_boundary = {})
        : costs_(std::move(costs)), install_(std::move(install)), lookup_keys_(std::move(lookup_keys)),
          phase_boundary_(std::move(phase_boundary)) {}
    void StartCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void StopCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void ReadCollected(google::protobuf::RpcController*, const ReadRequest*, ReadReply*, google::protobuf::Closure*) override;
    void GetPageKeys(google::protobuf::RpcController*, const PageKeysRequest*, PageKeysReply*, google::protobuf::Closure*) override;
    void InstallRules(google::protobuf::RpcController*, const RuleSet*, Ack*, google::protobuf::Closure*) override;
    void PhaseBoundary(google::protobuf::RpcController*, const PhaseBoundaryRequest*, Ack*, google::protobuf::Closure*) override;
};

// Hosted by remote_node. One window at a time, no workload barrier.
class CollectionCoordinatorImpl : public CollectionCoordinator {
    bthread::Mutex control_;
    uint64_t window_number_ = 0; // assigned under control_
    std::vector<std::unique_ptr<brpc::Channel>> nodes_;
    mutable std::mutex snapshot_mutex_;
    std::shared_ptr<const WorkloadIndex> snapshot_;
    std::atomic<bool> workload_finished_{false};
    // Internal optimization has no incoming RPC controller.
    void CollectWindow(google::protobuf::RpcController*, const CollectRequest&, CollectReply&,
                       const std::string& directory = {}, PhaseStats* stats = nullptr,
                       WorkloadIndex::Purpose purpose = WorkloadIndex::Purpose::Replay);
    std::string Publish(const RuleSet&);
public:
    CollectionCoordinatorImpl(const std::vector<std::string>& hosts, const std::vector<int>& ports);
    // Latest successful window; readers can retain it while the next is collected.
    std::shared_ptr<const WorkloadIndex> Snapshot() const;
    void Collect(google::protobuf::RpcController*, const CollectRequest*, CollectReply*, google::protobuf::Closure*) override;
    // Invoked by meta server at its existing workload-start/prewarm barrier.
    void Optimize(const OptimizeRequest&, OptimizeReply&);
    std::string PhaseBoundary(PhaseBoundaryRequest::Action);
    void WorkloadFinished() {
        workload_finished_.store(true);
        std::lock_guard<bthread::Mutex> wait(control_); // drain RPC collection before nodes leave the barrier
    }
};
} // namespace hybrid
