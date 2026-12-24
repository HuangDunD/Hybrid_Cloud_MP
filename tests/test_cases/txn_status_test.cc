#include "dtx/txn_status.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>

namespace {
using namespace compute_node_service;

void Expect(const TxnStatus& actual, TxnState state, uint64_t commit = 0, bool participant = false) {
    if (actual.state != state || actual.commit_ts != commit || actual.participant_commit != participant) {
        std::fprintf(stderr, "Unexpected status (%d, %llu, %d), expected (%d, %llu, %d)\n",
                     int(actual.state), (unsigned long long)actual.commit_ts, int(actual.participant_commit),
                     int(state), (unsigned long long)commit, int(participant));
        std::abort();
    }
}

void Lifecycle() {
    TxnStatusTable table;
    const uint64_t first = (127ULL << 8) | 1;
    const uint64_t peer = (127ULL << 8) | 2;
    const uint64_t next = (128ULL << 8) | 1;
    table.OnTxnBegin(first);
    table.OnTxnBegin(peer);
    Expect(table.QueryTxnStatus(first), TXN_ACTIVE);
    table.PublishTxnStatus(first, {TXN_COMMITTED, 0, true});
    Expect(table.QueryTxnStatus(first), TXN_COMMITTED, 0, true);
    Expect(table.QueryTxnStatus(peer), TXN_ACTIVE);
    table.FinishTx(first);
    table.FinishTx(peer, TxnStatus{TXN_ABORTED, 0});
    table.FinishTx(next, TxnStatus{TXN_COMMITTED, 42});
    Expect(table.QueryTxnStatus(first), TXN_COMMITTED, 0, true);
    Expect(table.QueryTxnStatus(peer), TXN_ABORTED);
    Expect(table.QueryTxnStatus(next), TXN_COMMITTED, 42);

    const auto empty = next + 256;
    Expect(table.QueryTxnStatus(empty), TXN_UNKNOWN);
    table.OnTxnBegin(empty);
    Expect(table.QueryTxnStatus(empty), TXN_ACTIVE);
    table.FinishTx(empty);
    Expect(table.QueryTxnStatus(empty), TXN_UNKNOWN);

    // Sparse recovery identifiers and ordinary (non-MVCC) timestamp batches.
    table.PublishTxnStatus(UINT64_MAX, {TXN_COMMITTED, 99});
    for (uint64_t ts = 1; ts <= 1024; ++ts) table.PublishTxnStatus(ts, {TXN_COMMITTED, ts});
    for (uint64_t ts = 1; ts <= 1024; ++ts) Expect(table.QueryTxnStatus(ts), TXN_COMMITTED, ts);
    Expect(table.QueryTxnStatus(UINT64_MAX), TXN_COMMITTED, 99);
    Expect(table.QueryTxnStatus(UINT64_MAX - 256), TXN_UNKNOWN);
}

void ConcurrentPublication() {
    TxnStatusTable table;
    constexpr uint64_t count = 20000;
    std::atomic<uint64_t> started{0};
    std::thread writer([&] {
        for (uint64_t i = 1; i <= count; ++i) {
            table.OnTxnBegin(i << 8);
            started.store(i);
            table.FinishTx(i << 8, TxnStatus{TXN_COMMITTED, i});
        }
    });
    // A published start cannot disappear between unregistering and storing its result.
    for (uint64_t i = 1; i <= count; ++i) {
        while (started.load() < i) std::this_thread::yield();
        const auto status = table.QueryTxnStatus(i << 8);
        if (status.state != TXN_ACTIVE) Expect(status, TXN_COMMITTED, i);
    }
    writer.join();
    for (uint64_t i = 1; i <= count; ++i) Expect(table.QueryTxnStatus(i << 8), TXN_COMMITTED, i);
}

void LongHistory() {
    TxnStatusTable table;
    constexpr uint64_t count = 2000000;
    for (uint64_t i = 1; i <= count; ++i) {
        table.FinishTx((i << 8) | 2, TxnStatus{TXN_COMMITTED, i});
    }
    for (uint64_t i = 1; i <= count; ++i) {
        Expect(table.QueryTxnStatus((i << 8) | 2), TXN_COMMITTED, i);
    }
}
}  // namespace

int main() {
    Lifecycle();
    ConcurrentPublication();
    LongHistory();
}
