#include "dtx/dtx.h"
#include "mvcc/row.h"

using ExecutionTiming = benchmark_stats::ExecutionTiming;

// 单节点 Lazy 的读写、提交和回滚入口。快照在 TxBegin 时固定，读取期间复用该快照。
// 这里的 start_ts 用作行锁持有者的身份；可见性比较使用 mvcc_snapshot_ 中的快照时间戳。
// 记录这份历史属于哪一行。除了页号和槽号，还带上表号、主键，读历史时一起核对。
undo::RowId DTX::MvccIdentity(table_id_t table, const Rid& rid, itemkey_t key) const {
    CHECK(table >= 0 && rid.page_no_ > 0 && rid.slot_no_ >= 0);
    return {uint32_t(table), uint32_t(rid.page_no_), uint32_t(rid.slot_no_), key};
}
namespace {
// Keep one acquired frame through an update, including business callbacks that can throw.
struct HeldWritePage {
    ComputeServer& server;
    Page& frame;
    benchmark_stats::ExecutionTiming* timing = nullptr;
    ~HeldWritePage() {
        const auto id = frame.get_page_id();
        benchmark_stats::ExecutionTiming::Scope release(timing, benchmark_stats::ExecutionTiming::Release);
        server.ReleaseXPage(id.table_id, id.page_no);
    }
};
// 比较业务副本和上次读取或安装时的基准，只关心业务值、删除标记。
// 锁字段变化不算业务更新；仅仅拿过写锁，不应该因此生成 undo。
bool Changed(const DataSetItem& item) {
    CHECK(item.mvcc_original && item.item_ptr->value_size == int(item.mvcc_original->value.size()));
    return item.item_ptr->valid != !item.mvcc_original->version.deleted ||
           memcmp(item.item_ptr->value, item.mvcc_original->value.data(), item.item_ptr->value_size) != 0;
}
}  // namespace

// 找本事务尚未写回主行的修改，让旧的“先取副本、再直接改值”路径也能读到自己的写入。
// 同一行可能有多个条目，从后往前找最近的已修改副本；找不到就交给主行和 undo 读取流程。
// 这里只构造供本事务读取的行，不分配 undo，也不修改共享页面。
std::optional<undo::RowImage> DTX::PrivateMvcc(table_id_t table, itemkey_t key) const {
    const auto aliases = mvcc_write_aliases_.find({table, key});
    if (aliases == mvcc_write_aliases_.end()) return std::nullopt;
    for (auto it = aliases->second.rbegin(); it != aliases->second.rend(); ++it) {
        const auto& item = read_write_set[*it].second;
        if (Changed(item)) {
            auto row = *item.mvcc_original;
            row.value.assign(reinterpret_cast<char*>(item.item_ptr->value), item.item_ptr->value_size);
            row.version = {mvcc_snapshot_->context().id, false, item.item_ptr->valid == 0};
            return row;
        }
    }
    return std::nullopt;
}

// 执行读写集合中尚未处理的条目。读取先看自己的私有修改，否则按固定快照找可见版本；
// 写入交给 FetchMvccWrite 取得行锁、检查 SI 冲突，并执行更新回调。
// fail_abort=false 时只标记失败并返回，由调用方稍后回滚；这个事务仍然不能提交。
// 找不到行或读到可见墓碑时，用 TX_VAL_NOTFOUND 报告，不当作事务冲突。
bool DTX::ExecuteLazy(bool fail_abort) {
    CHECK(mvcc_snapshot_ && (SYSTEM_MODE == 1 || SYSTEM_MODE == 4));
    if (tx_status == TXStatus::TX_ABORTING) {
        if (fail_abort) TxAbortWorkLoad();
        return false; // 上一次执行已经失败，不能靠再次 TxExe(false) 把事务变回可提交状态。
    }
    CHECK(insert_set.empty() && delete_set.empty())
        << "P3 supports existing-row updates and valid tombstones";
    const auto began = benchmark_stats::NowNs();
    stats_attempt.execution.Start(began);
    compute_server->OnTxnExecuted();
    tx_status = TXStatus::TX_EXE;
    const bool mix_routing = UsesMixRouting();
    const auto home = compute_server->getNodeID();
    // The pinned Hybrid rule needs only (table, key). Legacy MIX still needs
    // the physical page to select its executor. Only local writes keep a RID
    // at the Hybrid coordinator; delegated locks live at the participant.
    auto fetch_remote = [&](DataSetItem& item, itemkey_t key, size_t index, bool write, Rid& rid) {
        const auto table = item.item_ptr->table_id;
        if (mix_routing && hybrid_rules_) {
            item.node_id = MixExecutor(table, key, INDEX_NOT_FOUND, write);
            if (item.node_id != home) {
                Fetch2pcMvccBatch({{index, INDEX_NOT_FOUND}}, write, false);
                return true;
            }
        }
        rid = RidForUnlock(table, key);
        if (!mix_routing || rid.page_no_ == INVALID_PAGE_ID) return false;
        if (!hybrid_rules_) {
            item.node_id = MixExecutor(table, key, rid, write);
            if (item.node_id != home) {
                Fetch2pcMvccBatch({{index, rid}}, write, false);
                return true;
            }
        } else if (write) {
            mix_access_.try_emplace({table, key}, MixAccess{home});
        }
        return false;
    };
    for (size_t index = 0; index < read_only_set.size(); ++index) {
        auto& entry = read_only_set[index];
        auto& item = entry.second;
        if (item.is_fetched) continue;
        const auto table = item.item_ptr->table_id;
        const auto key = entry.first;
        Rid rid;
        if (fetch_remote(item, key, index, false, rid)) continue;
        if (rid.page_no_ == INVALID_PAGE_ID) {
            if (hybrid_observation_.Active())
                hybrid_observation_.Visit(table, key, -1, compute_server->getNodeID(), false);
            item.item_ptr->valid = 0;
            item.is_fetched = true;
            tx_status = TXStatus::TX_VAL_NOTFOUND;
            continue;
        }
        if (hybrid_observation_.Active())
            hybrid_observation_.Visit(table, key, rid.page_no_, compute_server->getNodeID(), false);
        auto private_row = PrivateMvcc(table, key);
        undo::RowImage row;
        if (private_row)
            row = *private_row;
        else if (mix_routing) {
            row = stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::LocalRecord, [&] {
                return compute_server->Read2pcVisibleRow(table, rid, *mvcc_snapshot_, nullptr,
                    stats_attempt.execution.diagnose ? &stats_attempt.execution : nullptr);
            });
            CHECK(row.id.key == key);
        } else {
            const auto hdr = compute_server->get_file_hdr_cached(table);
            auto* data = stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::Acquire, [&] {
                return compute_server->FetchSPage(table, rid.page_no_, -1, benchmark_stats::Execute);
            });
            benchmark_stats::ExecutionTiming::Scope check(&stats_attempt.execution, benchmark_stats::ExecutionTiming::Check);
            row = stats_attempt.execution.Measure(ExecutionTiming::RowCopy, [&] {
                return mvcc::CopyRow(data, *hdr, MvccIdentity(table, rid, key));
            });
            // 当前值和版本信息已经复制出来，先放主页面锁，再去查可能需要取页的 undo 链。
            stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::Release, [&] { ReleaseSPage(table, rid.page_no_); });
            row = stats_attempt.execution.Measure(ExecutionTiming::ReadVisibility, [&] {
                return compute_server->Mvcc().VisibleRow(*mvcc_snapshot_, std::move(row));
            });
        }
        mvcc::CopyToItem(*item.item_ptr, row);
        item.is_fetched = true;
        if (row.version.deleted) tx_status = TXStatus::TX_VAL_NOTFOUND;
    }
    for (size_t index = 0; index < read_write_set.size(); ++index) {
        auto& entry = read_write_set[index];
        auto& item = entry.second;
        if (item.is_fetched || item.missing_rid) continue;
        Rid rid;
        if (fetch_remote(item, entry.first, index, true, rid)) {
            if (tx_status == TXStatus::TX_ABORTING) break;
            continue;
        }
        if (rid.page_no_ == INVALID_PAGE_ID) {
            if (hybrid_observation_.Active())
                hybrid_observation_.Visit(item.item_ptr->table_id, entry.first, -1, compute_server->getNodeID(), true);
            item.item_ptr->valid = 0;
            item.is_fetched = true;
            tx_status = TXStatus::TX_VAL_NOTFOUND;
            continue;
        }
        if (!FetchMvccWrite(index, entry.first, rid)) {
            tx_status = TXStatus::TX_ABORTING;
            break;
        }
    }
    stats_attempt.ExecuteFinished(began);
    tx_exe_time += (benchmark_stats::NowNs() - began) / 1e9;
    if (tx_status == TXStatus::TX_ABORTING) {
        if (fail_abort) TxAbortWorkLoad();
        return false;
    }
    return true;
}

// 为这一行取得写权限，并检查它是否已被别人在本事务快照之后提交过。
// 行锁冲突直接返回 false；SI 冲突也返回 false，已拿到的锁由 Abort 释放。
// 有更新回调就立即执行并安装到主行；没有回调则先交出私有副本，后续修改在提交时写回。
bool DTX::FetchMvccWrite(size_t index, itemkey_t key, const Rid& rid) {
    benchmark_stats::ExecutionTiming::Scope check(&stats_attempt.execution, benchmark_stats::ExecutionTiming::Check);
    auto& item = read_write_set[index].second;
    const auto table = item.item_ptr->table_id;
    const auto id = MvccIdentity(table, rid, key);
    const auto hdr = compute_server->get_file_hdr_cached(table);
    const auto home = compute_server->getNodeID();
    if (hybrid_observation_.Active())
        hybrid_observation_.Visit(table, key, rid.page_no_, home, true);
    auto private_row = PrivateMvcc(table, key);
    const auto epoch = hybrid_observation_.Id();
    page_cost::TxnLockSample observation;
    auto* sample = epoch ? &observation : nullptr;
    auto finish_lock = [&](bool rejected) {
        if (!sample) return;
        sample->Finish(rejected);
        compute_server->get_node()->page_cost_stats_.RecordTxnLock(epoch, table, rid.page_no_, sample->route,
            sample->elapsed_ns, rejected, sample->transferred);
    };
    for (;;) {
        // 页 X 权限保护锁字段的检查和修改；留下的行写锁负责阻止其他事务覆盖这一行。
        Page* page = stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::Acquire, [&] {
            return compute_server->FetchXPage(table, rid.page_no_, -1, benchmark_stats::Execute,
                sample, false, nullptr, stats_attempt.execution.diagnose ? &stats_attempt.execution.write : nullptr);
        });
        if (sample) sample->Resume();
        const bool resolved = stats_attempt.execution.Measure(ExecutionTiming::OldWriter, [&] {
            return compute_server->ResolveFinishedWriter(table, rid, tx_id, start_ts, home, page,
                                                        &stats_attempt.execution, sample);
        });
        CHECK(resolved);
        auto* disk = mvcc::RowAt(page->get_data(), *hdr, id);
        if (disk->lock == UNLOCKED ||
            (disk->lock == EXCLUSIVE_LOCKED && disk->timeStamp == start_ts && disk->txn_home_node == home)) {
            HeldWritePage held{*compute_server, *page, &stats_attempt.execution};
            {
                ExecutionTiming::Scope lock(&stats_attempt.execution, ExecutionTiming::WriteLock);
                if (disk->lock == UNLOCKED) {
                    disk->lock = EXCLUSIVE_LOCKED;
                    disk->timeStamp = start_ts;
                    disk->txn_home_node = home;
                    disk->lock_wait_record_node = home;
                    page->set_dirty(true);
                    compute_server->AddLockLog(tx_id, table, rid, EXCLUSIVE_LOCKED,
                                               reinterpret_cast<RmPageHdr*>(page->get_data()), start_ts, home, home);
                }
                RecordLockedRid(table, key, rid);
            }
            finish_lock(false);
            auto before = stats_attempt.execution.Measure(ExecutionTiming::RowCopy, [&] {
                return mvcc::CopyRow(*disk, id);
            });
            const bool allowed = stats_attempt.execution.Measure(ExecutionTiming::WriteConflictCheck, [&] {
                return compute_server->Mvcc().WriteAllowed(*mvcc_snapshot_, before);
            });
            if (!allowed) {
                mvcc_write_conflict = true;
                return false;
            }
            // Aliases may contain an uninstalled private value. Undo always captures the physical row.
            const auto& visible = private_row ? *private_row : before;
            {
                ExecutionTiming::Scope copy(&stats_attempt.execution, ExecutionTiming::RowCopy);
                mvcc::CopyToItem(*item.item_ptr, visible);
                item.mvcc_original = visible;
            }
            item.is_fetched = true;
            mvcc_write_aliases_[{table, key}].push_back(index);
            if (visible.version.deleted && WORKLOAD_MODE != 4) {
                tx_status = TXStatus::TX_VAL_NOTFOUND;
                return true;
            }
            if (!item.update) return true;
            benchmark_stats::ExecutionTiming::Scope update(&stats_attempt.execution, benchmark_stats::ExecutionTiming::Update);
            item.update(*item.item_ptr);
            item.update = {};
            item.update_done = true;
            return InstallLockedMvcc(item, rid, before, *page, *disk);
        }
        CHECK(disk->lock == EXCLUSIVE_LOCKED && disk->timeStamp > 0);
        finish_lock(true);
        stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::Release, [&] { ReleaseXPage(table, rid.page_no_); });
        return false;   // 行锁冲突：本事务立即失败，由调用方回滚
    }
}

// 把一次实际修改安装到共享主行，调用前必须已经持有该行的写锁。
// 顺序是：复制旧行 → 保存完整 undo → 安装新值、创建者、删除标记和 undo 链头 → 记录主行 redo。
// 这里只完成覆盖，不代表事务已经提交；其他事务仍按自己的快照决定是否沿 undo 读取。
bool DTX::InstallMvcc(DataSetItem& item, itemkey_t key, const Rid& rid) {
    CHECK(mvcc_snapshot_ && item.is_fetched && item.mvcc_original);
    const auto table = item.item_ptr->table_id;
    const auto hdr = compute_server->get_file_hdr_cached(table);
    auto* page = compute_server->FetchXPage(table, rid.page_no_, -1, benchmark_stats::Commit);
    HeldWritePage held{*compute_server, *page, &stats_attempt.execution};
    const auto id = MvccIdentity(table, rid, key);
    auto* disk = mvcc::RowAt(page->get_data(), *hdr, id);
    CHECK(disk->lock == EXCLUSIVE_LOCKED && disk->timeStamp == start_ts &&
          disk->txn_home_node == compute_server->getNodeID());
    auto before = mvcc::CopyRow(*disk, id);
    CHECK(compute_server->Mvcc().WriteAllowed(*mvcc_snapshot_, before));
    return InstallLockedMvcc(item, rid, before, *page, *disk);
}

// Reserve on the first install (or before allocating a SQL insert slot).
bool DTX::AdmitLazyUndo() {
    if (!mvcc_undo_requested_) {
        mvcc_undo_requested_ = true;
        mvcc_undo_full = !compute_server->Mvcc().Undo().AdmitNewWrite(mvcc_snapshot_->context());
    }
    return !mvcc_undo_full;
}

bool DTX::InstallLockedMvcc(DataSetItem& item, const Rid& rid, undo::RowImage& before,
                            Page& page, DataItem& disk) {
    benchmark_stats::ExecutionTiming::Scope update(&stats_attempt.execution, benchmark_stats::ExecutionTiming::Update);
    itemkey_t key = before.id.key;
    const auto table = item.item_ptr->table_id;
    // 同一行可能被加入读写集合多次。安装后同步当前及更早条目的副本和基准，
    // 避免提交时又把旧副本写回去；后面的条目保留自己的后续修改。
    auto synchronize = [&](const undo::RowImage& installed) {
        for (size_t index : mvcc_write_aliases_.at({table, key})) {
            auto& view = read_write_set[index].second;
            if (&view == &item)
                mvcc::SetPrivateRowHeader(*view.item_ptr, installed);
            else
                mvcc::CopyToItem(*view.item_ptr, installed);
            view.mvcc_original = installed;
            view.value_installed = true;
            if (&view == &item) break;
        }
    };
    CHECK(item.item_ptr->value_size == int(before.value.size()) && item.item_ptr->valid <= 1);
    const std::string_view value(reinterpret_cast<const char*>(item.item_ptr->value), before.value.size());
    const bool deleted = item.item_ptr->valid == 0;
    if (before.value == value && before.version.deleted == deleted) {
        synchronize(before);
        return true;  // 只加锁或最终值没有变化，不追加 undo，也不改变版本创建者。
    }
    // Append 会先把 undo 页的 redo 放入本节点 WAL，主行引用它的 redo 必须排在后面。
    if (!AdmitLazyUndo()) return false;
    std::optional<undo::ValueChange> change;
    const auto ref = stats_attempt.execution.Measure(benchmark_stats::ExecutionTiming::Undo, [&] {
        return compute_server->Mvcc().Undo().Append(mvcc_snapshot_->context().id, before, value, &change);
    });
    if (ref.empty()) {
        mvcc_undo_full = true;
        return false;
    }
    undo::RowImage after{before.id, {mvcc_snapshot_->context().id, false, deleted}, ref, std::string(value)};
    mvcc::InstallRow(disk, after);
    page.set_dirty(true);
    const auto lsn = compute_server->AddMvccUpdateLog(tx_id, before, after,
        reinterpret_cast<RmPageHdr*>(page.get_data()), false, nullptr, change);
    CHECK(ref.page.writer == uint32_t(compute_server->getNodeID()) && lsn > ref.lsn)
        << "same-writer WAL order: undo redo must precede the main-row redo";
    // Lazy 和 MIX 本地写保留每行第一次覆盖前的镜像。
    mvcc_tail_ = ref;
    ++mvcc_writes_;
    if (hybrid_observation_.Active())
        hybrid_observation_.Changed(table, key, rid.page_no_, compute_server->getNodeID());
    if (UsesMixRouting()) {
        auto& route = mix_access_.at({table, key});
        CHECK(route.executor == compute_server->getNodeID());
        route.installed = ref;
        route.install_lsn = lsn;
    }
    synchronize(after);
    if (compute_server->UsesDeferredAbort() && (before.version.initial || !(before.version.creator == after.version.creator)))
        lazy_before_.push_back(std::move(before));
    return true;
}

// All row versions must name this creator before a new snapshot can include C.
LLSN DTX::CommitMvccWriter(const mvcc::Context& context) {
    mvcc_commit_started_ = true;
    commit_ts = compute_server->Mvcc().AllocateCommitTs(context);
    compute_server->RunMvccGate(context.id, context.id.home, "tso_reserved");
    auto* end = new MvccCommitLogRecord(context.id.home, context.id.local, commit_ts);
    const auto durable_lsn = compute_server->AppendLogAndWait(end, benchmark_stats::CommitLog, -1, &context);
    ++cnt_commit_log;
    return durable_lsn;
}

bool DTX::FlushLazyWrites() {
    for (auto& entry : read_write_set) {
        auto& item = entry.second;
        if (UsesMixRouting() && item.node_id != compute_server->getNodeID()) continue;
        if (item.is_fetched && item.mvcc_original && Changed(item) &&
            !InstallMvcc(item, entry.first, RidForUnlock(item.item_ptr->table_id, entry.first))) {
            return false;
        }
    }
    return true;
}

// 提交前先补写尚未安装的私有修改，再封口 undo，等待本事务所需的 WAL 持久化。
// 有实际覆盖才申请提交时间戳；只读或只加锁的事务走无业务写入的结束路径。
// 提交发布完成后，才通知等待者并尝试清理行锁；没能立即清掉的物理锁仍按 Lazy 方式处理。
bool DTX::CommitLazy() {
    CHECK(mvcc_snapshot_);
    if (tx_status == TXStatus::TX_ABORTING) {
        AbortLazy();
        return false;
    }
    if (!FlushLazyWrites()) {
        tx_status = TXStatus::TX_ABORTING;
        AbortLazy();
        return false;
    }
    auto& runtime = compute_server->Mvcc();
    if (mvcc_undo_requested_) runtime.Undo().Finish(mvcc_snapshot_->context().id);
    commit_ts = 0;
    // A lock-only transaction has no new version to make durable. Recovery
    // identifies physical owners from lock WAL and clears their locks at boot.
    if (mvcc_writes_ > 0) CommitMvccWriter(mvcc_snapshot_->context());
    CHECK(bool(commit_ts) == (mvcc_writes_ > 0));
    runtime.End(*mvcc_snapshot_, commit_ts ? mvcc::State::Committed : mvcc::State::ReadOnlyFinished);
    mvcc_snapshot_.reset();
    // 事务已经完成发布，后续写者此后才能接手这些行。
    // participant_commit 标记 MIX 事务也锁过不归自己写的行。
    compute_server->txn_status()->FinishTx(
        start_ts, TxnStatus{compute_node_service::TXN_COMMITTED, commit_ts, UsesMixRouting()});
    for (const auto& entry : locked_locks_)
        compute_server->TryCleanCommittedRecord(entry.first.table_id, entry.second, entry.first.key, tx_id,
                                                start_ts, commit_ts, UsesMixRouting()
                                                    ? std::optional<node_id_t>(compute_server->getNodeID()) : std::nullopt);
    tx_status = TXStatus::TX_COMMIT;
    return true;
}

void DTX::RollbackLazyWrites() {
    auto& runtime = compute_server->Mvcc();
    if (compute_server->UsesDeferredAbort()) {
        // Before publishing ABORTED, restore locally accessible rows or cache
        // their first pre-image. Keep every lock until publication.
        for (auto& before : lazy_before_)
            compute_server->TryRollbackLocalRow(std::move(before), start_ts);
        lazy_before_.clear();
        if (mvcc_undo_requested_) runtime.Undo().Finish(mvcc_snapshot_->context().id);
        return;
    }
    auto ref = mvcc_tail_;
    for (uint64_t sequence = mvcc_writes_; sequence > 0; --sequence) {
        benchmark_stats::ScopedTimer timer(benchmark_stats::undo_rollback_step);
        CHECK(!ref.empty());
        const auto record = runtime.Undo().ReadRollback(ref, mvcc_snapshot_->context().id, sequence);
        const auto& id = record.old.id;
        const Rid rid{int(id.page), int(id.slot)};
        const auto hdr = compute_server->get_file_hdr_cached(id.table);
        Page* page = compute_server->FetchXPage(id.table, rid.page_no_, -1, benchmark_stats::Abort);
        auto* disk = mvcc::RowAt(page->get_data(), *hdr, id);
        CHECK(disk->lock == EXCLUSIVE_LOCKED && disk->timeStamp == start_ts &&
              disk->txn_home_node == compute_server->getNodeID());
        auto current = mvcc::CopyRow(*disk, id);
        CHECK(current.version.creator == mvcc_snapshot_->context().id && current.previous == ref);
        // 恢复旧值、旧创建者、删除标记和旧链头，当前锁持有者及等待信息保持不变。
        const auto old = record.RestorePrevious(current, ref);
        mvcc::InstallRow(*disk, old);
        page->set_dirty(true);
        compute_server->AddMvccUpdateLog(tx_id, current, old, reinterpret_cast<RmPageHdr*>(page->get_data()), true);
        ReleaseXPage(old.id.table, rid.page_no_);
        // previous_txn 串起本事务的修改顺序；old.previous 是同一行的历史，不能拿来遍历事务。
        ref = record.previous_txn;
    }
    CHECK(ref.empty());
    if (mvcc_undo_requested_) runtime.Undo().Finish(mvcc_snapshot_->context().id);
}

void DTX::EnqueueMvccAbort(const mvcc::Context& context) {
    CHECK(!mvcc_commit_started_ && context.id.home == compute_server->getNodeID());
    // No commit or vote can follow. Cold recovery undoes undecided installs
    // and clears residual locks even if this buffered outcome is lost.
    const auto lsn = compute_server->AddMetadataLog(
        new AbortLogRecord(0, context.id.home, context.id.local));
    CHECK_GT(lsn, 0);
}

// Lazy / NO_WAIT 只就地恢复有本地 X 权限的空闲行。已迁走的行由后续写者依据 TIT 恢复。
// 先完成本事务的行 redo 和 undo 封口，Abort 入队后即可发布结果、清理行锁。
void DTX::AbortLazy() {
    if (tx_status == TXStatus::TX_ABORT) return;
    CHECK(mvcc_snapshot_ && !mvcc_commit_started_);
    const auto began = benchmark_stats::NowNs();
    const auto context = mvcc_snapshot_->context();
    RollbackLazyWrites();
    EnqueueMvccAbort(context);
    compute_server->Mvcc().End(*mvcc_snapshot_, mvcc::State::Aborted);
    mvcc_snapshot_.reset();
    compute_server->txn_status()->FinishTx(start_ts, TxnStatus{compute_node_service::TXN_ABORTED, 0});
    for (const auto& entry : locked_locks_) {
        const auto table = entry.first.table_id;
        const auto rid = entry.second;
        const auto id = MvccIdentity(table, rid, entry.first.key);
        if (compute_server->UsesDeferredAbort()) {
            compute_server->TryUnlockAbortedRow(id, start_ts);
            continue;
        }
        const auto hdr = compute_server->get_file_hdr_cached(table);
        Page* page = compute_server->FetchXPage(table, rid.page_no_, -1, benchmark_stats::Abort);
        auto* disk = mvcc::RowAt(page->get_data(), *hdr, id);
        if (disk->lock == EXCLUSIVE_LOCKED && disk->timeStamp == start_ts &&
            disk->txn_home_node == context.id.home)
            compute_server->ApplyAbortUnlock(*page, *disk, id);
        ReleaseXPage(table, rid.page_no_);
    }
    Abort();
    stats_attempt.Add(benchmark_stats::Abort, began);
    stats_attempt.Finish(stats_totals, SYSTEM_MODE, stats_attempt.remote_row_fetch, false);
    FinishHybridObservation(false);
}

DataItemPtr DTX::SqlVisibleRow(undo::RowImage row) {
    CHECK(WORKLOAD_MODE == 4 && mvcc_snapshot_);
    if (hybrid_observation_.Active())
        hybrid_observation_.Visit(row.id.table, row.id.key, row.id.page, compute_server->getNodeID(), false);
    row = compute_server->Mvcc().VisibleRow(*mvcc_snapshot_, std::move(row));
    if (row.version.deleted) return nullptr;
    auto item = std::make_shared<DataItem>(row.id.table);
    mvcc::CopyToItem(*item, row);
    return item;
}

void DTX::SqlWrite(table_id_t table, itemkey_t key, Rid rid, bool insert,
                   const std::function<void(DataItem&)>& change) {
    CHECK(WORKLOAD_MODE == 4 && mvcc_snapshot_);
    AddToReadWriteSet(std::make_shared<DataItem>(table), key, [insert, change](DataItem& row) {
        if (insert && row.valid) throw std::runtime_error("Abort: duplicate primary key");
        CHECK(insert || row.valid);
        change(row);
    });
    if (FetchMvccWrite(read_write_set.size() - 1, key, rid)) return;
    tx_status = TXStatus::TX_ABORTING;
    if (mvcc_undo_full) throw std::runtime_error("Abort: undo capacity exhausted");
    throw std::runtime_error(mvcc_write_conflict ? "Abort: SI write conflict" : "Abort: writer conflict");
}

Rid DTX::ReserveSqlSlot(table_id_t table, itemkey_t& key, bool indexed, const RmFileHdr& file) {
    auto* server = compute_server;
    CHECK(mvcc_snapshot_ && WORKLOAD_MODE == 4);
    if (!AdmitLazyUndo())
        throw std::runtime_error("Abort: undo capacity exhausted");
    const int stride = file.record_size_ + sizeof(itemkey_t);
    for (int attempt = 0; ; ++attempt) {
        page_id_t page_id = attempt < 2 ? server->search_free_page(table, stride) : INVALID_PAGE_ID;
        if (page_id == INVALID_PAGE_ID) page_id = server->rpc_create_page(table);
        CHECK(page_id > 0);
        Page* page = server->FetchXPage(table, page_id);
        char* bitmap = page->get_data() + sizeof(RmPageHdr);
        int slot = Bitmap::first_bit(false, bitmap, file.num_records_per_page_);
        if (slot == file.num_records_per_page_) {
            server->update_page_space(table, page_id, 0);
            server->ReleaseXPage(table, page_id);
            continue;
        }
        Rid rid{page_id, slot};
        // The unique index claims the key under its leaf X latch. Until the heap
        // page is released a reader of the new RID cannot see a partial slot.
        if (indexed) {
            auto leaf = server->bl_indexes[table]->insert_entry(&key, rid);
            if (leaf == INVALID_PAGE_ID) {
                server->ReleaseXPage(table, page_id);
                throw std::runtime_error("Abort: concurrent duplicate primary key");
            }
        } else {
            key = (uint64_t(uint32_t(page_id)) << 32) | uint32_t(slot);
        }
        char* tuple = bitmap + file.bitmap_size_ + slot * stride;
        memcpy(tuple, &key, sizeof(key));
        auto* bytes = tuple + sizeof(key);
        DataItem absent(table, file.record_size_ - int(sizeof(DataItem)));
        memset(absent.value, 0, absent.value_size);
        absent.valid = 0;
        absent.lock = EXCLUSIVE_LOCKED;
        absent.timeStamp = start_ts;
        absent.txn_home_node = absent.lock_wait_record_node = server->getNodeID();
        absent.Serialize(bytes);
        Bitmap::set(bitmap, slot);
        auto* hdr = reinterpret_cast<RmPageHdr*>(page->get_data());
        ++hdr->num_records_;
        page->set_dirty(true);
        server->AddInsertLog(tx_id, &absent, &key, absent.value, rid, hdr);
        RecordLockedRid(table, key, rid);
        const int free = Bitmap::getfreeposnum(bitmap, file.num_records_per_page_);
        server->update_page_space(table, page_id, free * stride);
        server->ReleaseXPage(table, page_id);
        return rid;
    }
}
