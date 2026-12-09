#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <vector>
#include <brpc/channel.h>
#include <bthread/mutex.h>
#include "hybrid/collection.h"
#include "hybrid/workload_index.h"

namespace hybrid {
class CollectionNodeImpl : public CollectionNode {
    std::mutex control_;
    std::function<std::vector<PageCost>(uint64_t)> costs_;
    std::function<std::string(const RuleSet&)> install_;
public:
    explicit CollectionNodeImpl(std::function<std::vector<PageCost>(uint64_t)> costs,
                                std::function<std::string(const RuleSet&)> install = {})
        : costs_(std::move(costs)), install_(std::move(install)) {}
    void StartCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void StopCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void ReadCollected(google::protobuf::RpcController*, const ReadRequest*, ReadReply*, google::protobuf::Closure*) override;
    void InstallRules(google::protobuf::RpcController*, const RuleSet*, Ack*, google::protobuf::Closure*) override;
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
                       const std::string& directory = {});
    std::string Publish(const RuleSet&);
public:
    CollectionCoordinatorImpl(const std::vector<std::string>& hosts, const std::vector<int>& ports);
    // Latest successful window; readers can retain it while the next is collected.
    std::shared_ptr<const WorkloadIndex> Snapshot() const;
    void Collect(google::protobuf::RpcController*, const CollectRequest*, CollectReply*, google::protobuf::Closure*) override;
    // Invoked by meta server at its existing workload-start/prewarm barrier.
    void Optimize(const OptimizeRequest&, OptimizeReply&);
    void WorkloadFinished() {
        workload_finished_.store(true);
        std::lock_guard<bthread::Mutex> wait(control_); // drain RPC collection before nodes leave the barrier
    }
};
} // namespace hybrid
