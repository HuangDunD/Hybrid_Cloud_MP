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
public:
    explicit CollectionNodeImpl(std::function<std::vector<PageCost>(uint64_t)> costs)
        : costs_(std::move(costs)) {}
    void StartCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void StopCollect(google::protobuf::RpcController*, const Window*, Ack*, google::protobuf::Closure*) override;
    void ReadCollected(google::protobuf::RpcController*, const ReadRequest*, ReadReply*, google::protobuf::Closure*) override;
};

// Hosted by remote_node. One window at a time, no workload barrier.
class CollectionCoordinatorImpl : public CollectionCoordinator {
    bthread::Mutex control_;
    std::vector<std::unique_ptr<brpc::Channel>> nodes_;
    mutable std::mutex snapshot_mutex_;
    std::shared_ptr<const WorkloadIndex> snapshot_;
public:
    CollectionCoordinatorImpl(const std::vector<std::string>& hosts, const std::vector<int>& ports);
    // Latest successful window; readers can retain it while the next is collected.
    std::shared_ptr<const WorkloadIndex> Snapshot() const;
    void Collect(google::protobuf::RpcController*, const CollectRequest*, CollectReply*, google::protobuf::Closure*) override;
};
} // namespace hybrid
