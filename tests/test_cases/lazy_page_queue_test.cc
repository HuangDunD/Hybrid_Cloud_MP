#include "common/fatal_checks.h"
#include "GPLM/global_LR_page_lock.h"
#include "LPLM/local_LR_page_lock.h"

#include <future>
#include <thread>

namespace {
using namespace std::chrono_literals;

// Submissions to one pinned worker give a deterministic registration barrier:
// a task following a contended Acquire can run only after that fiber parks.
struct Worker {
    Scheduler scheduler{1, false, "page-queue-test"};
    int tid;
    Worker() {
        scheduler.start();
        tid = scheduler.getThreadIds().front();
    }
    ~Worker() { scheduler.stop(); }
    void Post(std::function<void()> fn) { scheduler.schedule(std::move(fn), tid); }
    void Barrier() {
        auto done = std::make_shared<std::promise<void>>();
        auto future = done->get_future();
        Post([done] { done->set_value(); });
        CHECK(future.wait_for(5s) == std::future_status::ready);
    }
};

bool Release(LRLocalPageLock& page, bool write) {
    const int remote = write ? page.tryUnlockExclusive() : page.tryUnlockShared().first;
    if (write) page.UnlockExclusive();
    else page.UnlockShared();
    if (remote) {
        page.BeginHandoff();
        page.FinishHandoff();
    } else {
        page.UnlockMtx();
    }
    return remote != 0;
}

void LocalAppendPermission() {
    LRLocalPageLock page(0);
    CHECK(!page.TryLockExclusiveLocal());
    CHECK(page.LockExclusive());
    page.LockRemoteOK(0);
    CHECK(!page.TryLockExclusiveLocal());
    CHECK(!Release(page, true));
    CHECK(page.TryLockExclusiveLocal());
    CHECK(!Release(page, true));
    CHECK(page.Pending(0, true) == 2);
    page.BeginHandoff();
    page.FinishHandoff();
    CHECK(!page.TryLockExclusiveLocal());
    CHECK(page.LockShared());
    page.LockRemoteOK(0);
    CHECK(!Release(page, false));
    CHECK(!page.TryLockExclusiveLocal());
}

void SparseLockLookup() {
    LRLocalPageLockTable locks(2);
    auto* initial = locks.GetLock(1);
    // Different sparse undo pages collide in the address cache. Creation and
    // replacement must always return the unique lock belonging to each page.
    constexpr page_id_t a = 10001, b = a + 127 * MAX_REMOTE_NODE_NUM;
    std::array<LRLocalPageLock*, 8> first{}, second{};
    std::vector<std::thread> workers;
    for (size_t i = 0; i < first.size(); ++i) {
        workers.emplace_back([&, i] {
            first[i] = locks.GetLock(a);
            second[i] = locks.GetLock(b);
            for (int j = 0; j < 1000; ++j) {
                CHECK(locks.GetLock(a) == first[i]);
                CHECK(locks.GetLock(b) == second[i]);
            }
        });
    }
    for (auto& worker : workers) worker.join();
    for (size_t i = 0; i < first.size(); ++i) {
        CHECK(first[i] == first[0] && second[i] == second[0] && first[i] != second[i]);
    }
    CHECK(locks.GetLock(1) == initial && first[0] != initial);
    CHECK(first[0]->LockExclusive());
    first[0]->LockRemoteOK(0);
    CHECK(!Release(*first[0], true));
    CHECK(!locks.GetLock(b)->TryLockExclusiveLocal());
    CHECK(locks.GetLock(a)->TryLockExclusiveLocal());
    CHECK(!Release(*first[0], true));
}

void LocalAndRemote(Worker& worker, bool fifo) {
    lazy_fifo_recall = fifo;
    LRLocalPageLock page(0);
    CHECK(page.LockExclusive());
    page.LockRemoteOK(0);
    std::vector<int> order;
    auto writer = [&](int id) {
        worker.Post([&, id] {
            bool needs_permission = page.LockExclusive();
            CHECK_EQ(needs_permission, id == (fifo ? 5 : 2));
            if (needs_permission) page.LockRemoteOK(0);
            order.push_back(id);
            CHECK_EQ(Release(page, true), fifo && id == 4);
        });
    };
    writer(2);
    writer(3);
    writer(4);
    worker.Barrier();
    CHECK_EQ(page.Pending(0, true), 0);
    page.UnlockMtx();
    writer(5);
    worker.Barrier();
    CHECK_EQ(Release(page, true), !fifo);
    // Repeated barriers allow each separately scheduled successor to run.
    for (int i = 0; i < 5; ++i) worker.Barrier();
    CHECK(order == std::vector<int>({2, 3, 4, 5}));
    CHECK_EQ(page.Pending(0, true), 2); // Idle recall.
    page.BeginHandoff();
    page.FinishHandoff();
}

void SharedPrefixAndUpgrade(Worker& worker) {
    lazy_fifo_recall = true;
    LRLocalPageLock page(0);
    CHECK(page.LockShared());
    page.LockRemoteOK(0);
    bool writer = false, reader = false;
    worker.Post([&] {
        CHECK(page.LockExclusive()); // S cannot satisfy this pre-recall writer.
        page.LockRemoteOK(0);
        writer = true;
        CHECK(!Release(page, true));
    });
    worker.Post([&] {
        CHECK(!page.LockShared());
        reader = true;
        CHECK(!Release(page, false));
    });
    worker.Barrier();
    CHECK_EQ(page.Pending(0, false), 0);
    page.UnlockMtx();
    CHECK(Release(page, false)); // Yield old S to break the upgrade cycle.
    worker.Barrier();
    worker.Barrier();
    CHECK(writer && reader);

    CHECK(!page.LockExclusive());
    unsigned readers = 0;
    for (int i = 0; i < 2; ++i) worker.Post([&] {
        CHECK(!page.LockShared());
        ++readers; // Retain both read grants.
    });
    worker.Barrier();
    CHECK(!Release(page, true));
    worker.Barrier();
    CHECK_EQ(readers, 2u);
    CHECK_EQ(page.Pending(0, true), 0);
    page.UnlockMtx();
    CHECK(!Release(page, false));
    CHECK(Release(page, false));
}

void AsyncGrant(Worker& worker, bool push_first) {
    LRLocalPageLock page(0);
    CHECK(page.LockShared());
    page.LockRemoteOK(0);
    CHECK(!Release(page, false));
    CHECK(page.LockExclusive());
    CHECK_EQ(page.Pending(0, false), 1); // Old S while upgrading.
    page.BeginHandoff();
    page.FinishHandoff();
    CHECK_EQ(page.Pending(0, true), 0);  // Recall of the future X before LockSuccess.
    page.UnlockMtx();
    bool done = false;
    worker.Post([&] {
        LRLocalPageLock::PushStats stats;
        CHECK(page.TryRemoteLockSuccess(0, nullptr, &stats));
        CHECK_EQ(stats.source_node, 1);
        page.LockRemoteOK(0);
        CHECK(Release(page, true));
        done = true;
    });
    worker.Barrier();
    if (push_first) page.RemotePushPageSuccess(1, 0);
    page.RemoteNotifyLockSuccess(true, false);
    page.UnlockMtx();
    if (!push_first) {
        worker.Barrier();
        CHECK(!done);
        page.RemotePushPageSuccess(1, 0);
    }
    worker.Barrier();
    CHECK(done);
}

void Eviction(Worker& worker, bool accepted, bool recall) {
    LRLocalPageLock page(0);
    CHECK(page.LockExclusive());
    page.LockRemoteOK(0);
    CHECK(!Release(page, true));
    CHECK(page.TryBeginEvict());
    bool ran = false;
    worker.Post([&] {
        CHECK_EQ(page.LockExclusive(), accepted);
        if (accepted) page.LockRemoteOK(0);
        ran = true;
        CHECK_EQ(Release(page, true), recall);
    });
    worker.Barrier();
    CHECK(!ran);
    if (recall) {
        CHECK(!accepted);
        CHECK_EQ(page.Pending(0, true), 0);
        page.UnlockMtx();
    }
    if (accepted) {
        CHECK_EQ(page.UnlockAny(), 2);
        page.UnlockRemoteOK();
    }
    page.EndEvict();
    worker.Barrier();
    CHECK(ran);
}

void ShutdownWithParkedFiber() {
    Scheduler scheduler(1, false, "stop-with-waiter");
    scheduler.start();
    LRLocalPageLock page(0);
    CHECK(page.LockExclusive());
    page.LockRemoteOK(0);
    std::promise<void> parked;
    auto registered = parked.get_future();
    bool finished = false;
    int tid = scheduler.getThreadIds().front();
    scheduler.schedule([&] {
        CHECK(!page.LockExclusive());
        finished = true;
        Release(page, true);
    }, tid);
    scheduler.schedule([&] { parked.set_value(); }, tid);
    registered.get();
    auto stopped = std::async(std::launch::async, [&] { scheduler.stop(); });
    CHECK(stopped.wait_for(20ms) == std::future_status::timeout);
    Release(page, true);
    CHECK(stopped.wait_for(5s) == std::future_status::ready);
    stopped.get();
    CHECK(finished);
}

class LocalManager final : public ComputeServerInterface {
public:
    brpc::Channel* GetComputeChannel(int) override { return nullptr; }
    void PushPageToOther(table_id_t, page_id_t, node_id_t, bool, bool, int) override {}
    int GetNodeID() override { return 0; }
    int Pending(page_id_t, bool, table_id_t, node_id_t) override { return 0; }
    void NotifyLockSuccess(const compute_node_service::LockSuccessRequest&) override {}
};

void ManagerReaderBatch() {
    LocalManager server;
    LR_GlobalPageLock::SetComputeServer(&server);
    GlobalValidInfo valid(0);
    LR_GlobalPageLock page(0, nullptr);
    page.Reset();
    CHECK(page.LockExclusive(0, 0, &valid, false));
    page.mutexUnlock();
    CHECK(!page.LockShared(1, 0, &valid, false));
    CHECK(!page.LockExclusive(2, 0, &valid, false));
    CHECK(!page.LockShared(3, 0, &valid, false));
    CHECK(page.UnlockAny(0));
    CHECK(page.TransferControl(0));
    CHECK(page.get_hold_lock_nodes() == std::list<node_id_t>{1});
    page.mutexUnlock();
    LR_GlobalPageLock::SetComputeServer(nullptr);
}
} // namespace

int main() {
    EnableFatalChecks();
    CHECK(hybrid::Local().Start(1));
    SparseLockLookup();
    LocalAppendPermission();
    Worker worker;
    for (int i = 0; i < 20; ++i) {
        LocalAndRemote(worker, true);
        LocalAndRemote(worker, false);
        SharedPrefixAndUpgrade(worker);
        AsyncGrant(worker, true);
        AsyncGrant(worker, false);
        Eviction(worker, false, false);
        Eviction(worker, true, false);
        Eviction(worker, false, true);
    }
    ManagerReaderBatch();
    ShutdownWithParkedFiber();
}
