#include "server.h"
#include "yes_trace.h"
#include "dtx/mvcc_2pc.h"
#include "mvcc/row.h"
#include "storage/prepared_log_record.h"
#include "worker/handler.h"
#include <unistd.h>
#include "workload/ycsb/ycsb_db.h"

namespace twopc_service {
namespace {
// The participant uses the same page-access primitive as its transaction mode.
Page* FetchPage(ComputeServer& server, table_id_t table, page_id_t page, bool exclusive,
                benchmark_stats::Stage phase = benchmark_stats::StageCount, bool delegated = false,
                page_cost::TxnLockSample* lock_sample = nullptr, page_cost::StorageFetch* request_storage = nullptr,
                benchmark_stats::FetchBreakdown* read_stages = nullptr) {
    if (SYSTEM_MODE == 2) {
        const auto epoch = phase == benchmark_stats::Execute && !delegated && table < 10000
            ? hybrid::Local().Active() : 0;
        const auto start = epoch ? benchmark_stats::NowNs() : 0;
        auto* frame = exclusive ? server.local_fetch_x_page(table, page) : server.local_fetch_s_page(table, page);
        if (epoch) server.get_node()->page_cost_stats_.RecordLocalFetch(epoch, table, page, exclusive,
                                                                       benchmark_stats::NowNs() - start);
        return frame;
    }
    CHECK(SYSTEM_MODE == 4);
    return exclusive ? server.rpc_lazy_fetch_x_page(table, page, phase, false, delegated, lock_sample, request_storage)
                     : server.rpc_lazy_fetch_s_page(table, page, phase, delegated, request_storage, read_stages);
}
void ReleasePage(ComputeServer& server, table_id_t table, page_id_t page, bool exclusive) {
    if (SYSTEM_MODE == 2) {
        if (exclusive) server.local_release_x_page(table, page);
        else server.local_release_s_page(table, page);
    } else {
        CHECK(SYSTEM_MODE == 4);
        if (exclusive) server.rpc_lazy_release_x_page(table, page);
        else server.rpc_lazy_release_s_page(table, page);
    }
}
size_t TupleOffset(const RmFileHdr& hdr, int slot) {
    CHECK(slot >= 0 && slot < hdr.num_records_per_page_);
    return sizeof(RmPageHdr) + OFFSET_PAGE_HDR + hdr.bitmap_size_ +
           size_t(slot) * (hdr.record_size_ + sizeof(itemkey_t));
}
itemkey_t KeyAt(const char* data, const RmFileHdr& hdr, int slot) {
    itemkey_t key;
    memcpy(&key, data + TupleOffset(hdr, slot), sizeof(key));
    return key;
}
DataItem* ItemAt(char* data, const RmFileHdr& hdr, int slot) {
    return reinterpret_cast<DataItem*>(data + TupleOffset(hdr, slot) + sizeof(itemkey_t));
}
undo::RowId Identify(table_id_t table, const Rid& rid, itemkey_t key) {
    return {uint32_t(table), uint32_t(rid.page_no_), uint32_t(rid.slot_no_), key};
}
char* EncodeRow(const undo::RowImage& row, const RmFileHdr& hdr) {
    CHECK(sizeof(DataItem) + row.value.size() == size_t(hdr.record_size_));
    char* out = new char[hdr.record_size_];
    DataItem copy(row.id.table, row.value.size());
    mvcc::CopyToItem(copy, row);
    memcpy(out, &copy, sizeof(DataItem));
    memcpy(out + sizeof(DataItem), row.value.data(), row.value.size());
    auto* item = reinterpret_cast<DataItem*>(out);
    item->value = reinterpret_cast<uint8_t*>(out + sizeof(DataItem));
    return out;
}
void RecordPageLsn(ComputeServer& server, table_id_t table, page_id_t page, LLSN lsn) {
    // Mode 2 re-fetches an evicted page relative to this local progress point.
    if (SYSTEM_MODE == 2)
        server.get_node()->getLocalPageLockTables(table)->GetLock(page)->set_newest_lsn(lsn);
}
void CheckParticipantLock(DataItem* item, uint64_t start_ts, node_id_t coordinator,
                          node_id_t participant) {
    CHECK(item->lock == EXCLUSIVE_LOCKED && item->timeStamp == start_ts &&
          item->txn_home_node == coordinator && item->lock_wait_record_node == participant)
        << "participant row lock does not belong to this transaction: lock=" << item->lock
        << " ts=" << item->timeStamp << " home=" << int(item->txn_home_node)
        << " queue=" << int(item->lock_wait_record_node) << " expected_ts=" << start_ts
        << " expected_home=" << coordinator << " expected_queue=" << participant;
}
}  // namespace

void TwoPCServiceImpl::AllPrepared(::google::protobuf::RpcController*,
                   const ::twopc_service::AllPreparedRequest* request,
                   ::twopc_service::AllPreparedResponse* response,
                   ::google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    // Signal only: never execute Commit or wait for other RPCs in this callback.
    response->set_ok(server->prepare_notifications_.Accept(*request));
}

void TwoPCServiceImpl::GetDataItem(::google::protobuf::RpcController* controller,
                    const ::twopc_service::GetDataItemRequest* request,
                    ::twopc_service::GetDataItemResponse* response,
                    ::google::protobuf::Closure* done){
    brpc::ClosureGuard done_guard(done);
    // 从本地取数据
    table_id_t table_id = request->item_id().table_id();
    page_id_t page_id = request->item_id().page_no();
    int slot_id = request->item_id().slot_id();
    bool lock = request->item_id().lock_data();

    if (request->has_mvcc()) {
        if (request->lookup_case() == GetDataItemRequest::kLookupKey) {
            const auto rid = server->ResolveKey(table_id, request->lookup_key());
            if (rid.page_no_ == INVALID_PAGE_ID) {
                // The coordinator exported this writer before issuing the RPC.
                if (lock) server->Mvcc().Participant(mvcc_2pc::DecodeContext(request->mvcc()));
                response->set_not_found(true);
                return;
            }
            page_id = rid.page_no_;
            slot_id = rid.slot_no_;
        }
        if (request->hybrid_collect_epoch_id()) response->set_observed_page_id(page_id);
        server->HandleMvccGetDataItem(request, response, table_id, page_id, slot_id, lock);
        if (NetworkLatency != 0) usleep(NetworkLatency);
        return;
    }

    // S 锁
    if(!lock){
        if (SYSTEM_MODE == 2){
            Page* page = server->local_fetch_s_page(table_id, page_id);
            response->set_data(page->get_data(), PAGE_SIZE);
            server->local_release_s_page(table_id, page_id);
        }else if (SYSTEM_MODE == 4){
            Page* page = server->rpc_lazy_fetch_s_page(table_id , page_id);
            response->set_data(page->get_data(), PAGE_SIZE);
            server->rpc_lazy_release_s_page(table_id, page_id);
        }else {
            assert(false);
        }
    }else{
        Page* page = nullptr;
        char* data = nullptr;
        if (SYSTEM_MODE == 2){
            page = server->local_fetch_x_page(table_id, page_id);
        }else if (SYSTEM_MODE == 4){
            page = server->rpc_lazy_fetch_x_page(table_id , page_id);
        }else {
            assert(false);
        }
        if (!server->ResolveFinishedWriter(table_id, Rid{page_id, slot_id},
                request->transaction_id(), request->start_ts(), request->requester_node(), page)) {
            server->ReleaseXPage(table_id, page_id);
            response->set_abort(true);
            return;
        }
        data = page->get_data();

        assert(page);
        char *bitmap = data + sizeof(RmPageHdr) + OFFSET_PAGE_HDR;
        RmFileHdr::ptr file_hdr = server->get_file_hdr_cached(table_id);
        char *slots = bitmap + file_hdr->bitmap_size_;
        char* tuple = slots + slot_id * (file_hdr->record_size_ + sizeof(itemkey_t));

        // 需要给这个元组加上排他锁
        DataItem* item =  reinterpret_cast<DataItem*>(tuple + sizeof(itemkey_t));
        tx_id_t tx_id = request->transaction_id();
        tx_id_t start_ts = request->start_ts();
        if(item->lock == UNLOCKED){
            item->lock = EXCLUSIVE_LOCKED;
            // 在元组内记录加锁事务的时间戳，后续访问可据此识别“本事务自持写锁”
            item->timeStamp = start_ts;
            // txn_home_node = 持有者事务所在节点（协调者），喂给等待状态的死锁链式走查
            item->txn_home_node = (uint8_t)request->requester_node();
            // 【修复】lock_wait_record_node = 真正管理这把锁的节点 = 本参与者：
            // 解锁/过户都发生在这里，等待方必须把队列注册到本节点。
            item->lock_wait_record_node = (uint8_t)server->get_node()->getNodeID();
            // 只在真正拿到锁之后才登记"本节点活跃事务"：
            // 若在检查锁之前登记，冲突路径（未拿锁就 abort）会让 active_txs_ 永久泄漏，
            // 而协调者的 Abort 只遍历 is_fetched 的写项，永远不会来 FinishTx。
            // 登记必须放在 ReleaseXPage 之前：等待方只有拿到页所有权后才能读到锁。
            server->txn_status()->OnTxnBegin(start_ts);
            page->set_dirty(true);
            response->set_data(data, PAGE_SIZE);

            LLSN page_new_lsn = server->AddLockLog(tx_id, table_id, {.page_no_ = page_id, .slot_no_ = slot_id}, EXCLUSIVE_LOCKED, (RmPageHdr*)(data), start_ts, (node_id_t)request->requester_node(), server->get_node()->getNodeID());
            if (SYSTEM_MODE == 2){
                server->get_node()->getLocalPageLockTables(table_id)->GetLock(page_id)->set_newest_lsn(page_new_lsn);
            }
        } else if (item->lock == EXCLUSIVE_LOCKED && item->timeStamp == start_ts &&
                   item->txn_home_node == (uint8_t)request->requester_node()) {
            // 写锁是本事务自己加的，允许继续
            response->set_data(data, PAGE_SIZE);
        } else {
            // 写锁是其它事务加的
            // 如果是 NO-WAIT 模式，那么直接回滚
            response->set_abort(true);
            // 否则就记录下当前持有锁的是谁，做锁等待关系图
            response->set_holder_ts(item->timeStamp);
            response->set_txn_home_node((int32_t)item->txn_home_node);
        }

        if (SYSTEM_MODE == 2){
            server->local_release_x_page(table_id, page_id);
        }else {
            server->rpc_lazy_release_x_page(table_id , page_id);
        }
    }

    // 添加模拟延迟
    if (NetworkLatency != 0)  usleep(NetworkLatency);
    return;
};

// maybe unused
void TwoPCServiceImpl::WriteDataItem(::google::protobuf::RpcController* controller,
                    const ::twopc_service::WriteDataItemRequest* request,
                    ::twopc_service::WriteDataItemResponse* response,
                    ::google::protobuf::Closure* done){
    brpc::ClosureGuard done_guard(done);
    // 从本地取数据
    table_id_t table_id = request->item_id().table_id();
    page_id_t page_id = request->item_id().page_no();
    int slot_id = request->item_id().slot_id();
    RmFileHdr::ptr file_hdr = server->get_file_hdr_cached(table_id);
    assert(request->data().size() == file_hdr->record_size_);
    char* write_remote_data = (char*)request->data().c_str();

    Page* page = server->local_fetch_x_page(table_id, page_id);
    char* data = page->get_data();
    char *bitmap = data + sizeof(RmPageHdr) + OFFSET_PAGE_HDR;
    char *slots = bitmap + file_hdr->bitmap_size_;
    char* tuple = slots + slot_id * (file_hdr->record_size_ + sizeof(itemkey_t));
    DataItem* item =  reinterpret_cast<DataItem*>(tuple + sizeof(itemkey_t));
    assert(item->lock == EXCLUSIVE_LOCKED);
    // Fix: Use correct pointer arithmetic and offsets. Skip header.
    memcpy((char*)item + sizeof(DataItem), write_remote_data + sizeof(DataItem), file_hdr->record_size_ - sizeof(DataItem));
    item->lock = UNLOCKED;
    server->local_release_x_page(table_id, page_id);

    // 添加模拟延迟
    if (NetworkLatency != 0)  usleep(NetworkLatency);
    return;
};

void TwoPCServiceImpl::Prepare(::google::protobuf::RpcController* controller,
                   const ::twopc_service::PrepareRequest* request,
                   ::twopc_service::PrepareResponse* response,
                   ::google::protobuf::Closure* done){
    const auto trace_start = yes_trace::enabled ? benchmark_stats::NowNs() : 0;
    brpc::ClosureGuard done_guard(done);
    const bool sample = server->OnlineCostActive() &&
        (prepared_2pc::IsLegacyPrepare(*request) ||
         prepared_2pc::ParticipantReplies(request->protocol_version()));
    page_cost::CommitCostReply cost_reply(sample ? &server->page_cost_model_.online : nullptr,
                                         sample ? response->mutable_cost() : nullptr);

    response->set_ok(false);
    if (SYSTEM_MODE != 2 && SYSTEM_MODE != 4) return;
    if (server->IsMvccWorkload() && !request->has_mvcc()) return;
    // The coordinator's request selects the transaction protocol. A node
    // can participate in either protocol regardless of its own coordinator
    // setting; Commit likewise uses its explicit LEGACY/PREPARED kind.
    if (prepared_2pc::IsLegacyPrepare(*request)) {
        const uint64_t tx_id = request->transaction_id();
        auto* log = new BatchEndLogRecord(tx_id, server->get_node()->getNodeID(), tx_id);
        global_prepare_log_count++;
        const LLSN prepare_lsn = server->AppendLogAndWait(
            log, benchmark_stats::PrepareLog, static_cast<int>(page_cost::LogPhase::Prepare));
        response->set_ok(true);
        response->set_durable_lsn(prepare_lsn);
        if (NetworkLatency != 0) usleep(NetworkLatency);
        return;
    }
    if (!server->IsLogEnabled() ||
        !prepared_2pc::ValidRequest(*request, server->UsesKeyLedger(request->mvcc().home(), server->getNodeID())) ||
        !PreparedLogRecord::FitsAfterInstall(*request) ||
        request->participant_node() != server->get_node()->getNodeID() ||
        request->identity().coordinator_node() >= ComputeNodeCount) return;
    for (int node : request->participants()) {
        if (node >= ComputeNodeCount) return;
    }
    const bool mvcc = request->has_mvcc();
    mvcc::Context mvcc_context{};
    bool inserted = false;
    auto context = server->prepared_txns_.Begin(*request, &inserted);
    if (!context) return; // same identity, conflicting write set/metadata
    if (!inserted) {
        const auto prefix = server->prepared_txns_.PreparePrefix(context);
        response->set_ok(prefix != 0);
        response->set_durable_lsn(prefix);
        return;
    }
    if (mvcc) {
        mvcc_context = mvcc_2pc::DecodeContext(request->mvcc());
        server->Mvcc().Participant(mvcc_context);
    }
    std::vector<std::shared_ptr<const undo::RowImage>> before_images;
    if (mvcc) before_images.reserve(context->request.writes_size());
    for (int i = 0; i < context->request.writes_size(); ++i) {
        auto& write = *context->request.mutable_writes(i);
        const auto& id = write.item_id();
        const table_id_t table_id = id.table_id();
        std::shared_ptr<const undo::RowImage> old;
        if (request->keys_only()) {
            old = server->Mvcc().Undo().LockedRow(mvcc_context.id, undo::Manager::LogicalKey{table_id, write.key()});
            if (!old) {
                server->prepared_txns_.Erase(context);
                return;
            }
            write.mutable_item_id()->set_page_no(old->id.page);
            write.mutable_item_id()->set_slot_id(old->id.slot);
        }
        const page_id_t page_id = id.page_no();
        // Validate IDs before consulting metadata or touching a page.
        if (table_id >= server->table_name_meta.size() ||
            write.table_name() != server->getTableNameByTableID(table_id)) {
            server->prepared_txns_.Erase(context);
            return;
        }
        // A Hybrid transaction pins an executor per key. Its participant lock ledger
        // below binds the transaction to this row even when another node manages the page.
        if (!(mvcc && server->HybridEnabled()) &&
            server->get_node_id_by_page_id(table_id, page_id) != request->participant_node()) {
            LOG(ERROR) << "Prepare rejected page partition: txn=" << request->transaction_id()
                       << " participant=" << request->participant_node()
                       << " table=" << table_id << " page=" << page_id;
            server->prepared_txns_.Erase(context);
            return;
        }
        const auto hdr = server->get_file_hdr_cached(table_id);
        if (hdr->record_size_ < sizeof(DataItem) ||
            write.value().size() != hdr->record_size_ - sizeof(DataItem) ||
            id.slot_id() >= hdr->num_records_per_page_ || page_id >= hdr->num_pages_) {
            server->prepared_txns_.Erase(context);
            return;
        }
        if (mvcc) {
            if (!old) old = server->Mvcc().Undo().LockedRow(mvcc_context.id, undo::Manager::WriteSlot{table_id, page_id, id.slot_id()});
            if (!old || old->version.deleted || old->id.key != write.key() ||
                request->start_ts() != ((mvcc_context.id.local << 8) | mvcc_context.id.home)) {
                server->prepared_txns_.Erase(context);
                return;
            }
            before_images.push_back(old);
            continue;
        }
        Page* page = FetchPage(*server, table_id, page_id, true, benchmark_stats::Commit);
        char* bitmap = page->get_data() + sizeof(RmPageHdr) + OFFSET_PAGE_HDR;
        char* tuple = bitmap + hdr->bitmap_size_ + id.slot_id() * (hdr->record_size_ + sizeof(itemkey_t));
        const auto* item = reinterpret_cast<const DataItem*>(tuple + sizeof(itemkey_t));
        itemkey_t key;
        memcpy(&key, tuple, sizeof(key));
        const bool valid = Bitmap::is_set(bitmap, id.slot_id()) && key == write.key() &&
            item->valid && item->table_id == table_id && item->value_size == write.value().size() &&
            item->lock == EXCLUSIVE_LOCKED && item->timeStamp == request->start_ts() &&
            item->txn_home_node == request->identity().coordinator_node() &&
            item->lock_wait_record_node == request->participant_node();
        ReleasePage(*server, table_id, page_id, true);
        if (!valid) {
            server->prepared_txns_.Erase(context);
            return;
        }
    }
    context->request.clear_keys_only(); // The participant now holds physical row identities.
    // Validate the whole write set before installing any provisional versions.
    if (mvcc && !server->mvcc_releases_.ExpectWriter(request->mvcc(), true)) {
        server->prepared_txns_.Erase(context);
        return;
    }
    const auto install_start = trace_start ? benchmark_stats::NowNs() : 0;
    LLSN last_install = 0;
    if (mvcc) {
        for (int i = 0; i < context->request.writes_size(); ++i) {
            auto* write = context->request.mutable_writes(i);
            const auto& old = *before_images[i];
            // Legacy installs at Commit and needs a standalone pre-image.
            const bool stamped = request->decision_rule() != PrepareRequest::LEGACY;
            std::optional<undo::ValueChange> change;
            const auto ref = stamped
                ? server->Mvcc().Undo().Append(mvcc_context.id, old, write->value(), &change)
                : server->Mvcc().Undo().Append(mvcc_context.id, old);
            CHECK(!ref.empty()) << "2PC Prepare lost a reserved undo page";
            write->set_undo(undo::EncodeRef(ref));
            if (stamped) {
                last_install = server->Install2pcMvccWrite(*write, mvcc_context, request->start_ts(),
                    request->identity().coordinator_node(), request->participant_node(),
                    write->value(), write->deleted(), ref, old, nullptr, change);
                // ROW_UPDATE carries the undo head in the prefix forced by
                // YES. Retries still compare the original context->payload.
                delete write->release_value();
            }
        }
        if (request->decision_rule() != PrepareRequest::LEGACY)
            server->RunMvccGate(mvcc_context.id, request->participant_node(), "commit");
    }
    const auto install_end = trace_start ? benchmark_stats::NowNs() : 0;
    LogFlushTiming batch;
    auto* log = new PreparedLogRecord(context->request, server->CompactPrepareLog() ? last_install : 0);
    const LLSN prepare_lsn = server->AppendLogAndWait(log, benchmark_stats::PrepareLog,
        sample ? static_cast<int>(page_cost::LogPhase::Prepare) : -1, nullptr, trace_start ? &batch : nullptr);
    const auto wal_done = trace_start ? benchmark_stats::NowNs() : 0;
    global_prepare_log_count++;
    server->prepared_txns_.MarkPrepared(context, prepare_lsn);
    response->set_ok(true);
    response->set_durable_lsn(prepare_lsn);
    if (mvcc) server->RunMvccGate(mvcc_context.id, request->participant_node(), "prepare");
    if (NetworkLatency != 0) usleep(NetworkLatency);
    if (trace_start) {
        const auto begin = std::max(batch.enqueued_ns, batch.previous_rpc_start_ns);
        const auto end = std::min(batch.dequeued_ns, batch.previous_rpc_end_ns);
        yes_trace::participants.append({uint64_t(request->identity().coordinator_node()),
            request->commit_ts(), uint64_t(request->participant_node()), install_start - trace_start,
            install_end - install_start, batch.enqueued_ns - install_end,
            batch.dequeued_ns - batch.enqueued_ns, end > begin ? end - begin : 0,
            batch.rpc_start_ns - batch.dequeued_ns, batch.rpc_end_ns - batch.rpc_start_ns,
            batch.storage_ns, batch.write_ns, batch.sync_ns, wal_done - batch.rpc_end_ns,
            benchmark_stats::NowNs() - wal_done});
    }
};

void add_milliseconds(struct timespec& ts, long long ms) {
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (ms % 1000) * 1000000;

    if (ts.tv_nsec >= 1000000000) {
        ts.tv_sec += ts.tv_nsec / 1000000000;
        ts.tv_nsec %= 1000000000;
    }
}

void TwoPCServiceImpl::Commit(::google::protobuf::RpcController* controller,
                    const ::twopc_service::CommitRequest* request,
                    ::twopc_service::CommitResponse* response,
                    ::google::protobuf::Closure* done){
    brpc::ClosureGuard done_guard(done);
    const bool prepared = request->kind() == CommitRequest::PREPARED;
    if (request->kind() == CommitRequest::REMOTE_SINGLE) {
        if (!request->has_mvcc()) return;
    } else if (request->kind() != CommitRequest::LEGACY && !prepared) return;
    if (server->IsMvccWorkload() && !request->has_mvcc()) return;
    if (request->has_mvcc()) {
        server->HandleMvccCommit(request, response, prepared);
        if (NetworkLatency != 0) usleep(NetworkLatency);
        return;
    }
    std::shared_ptr<prepared_2pc::Context> context;
    if (prepared) {
        if (!server->IsLogEnabled() || !request->has_identity() ||
            !prepared_2pc::ValidIdentity(request->identity()) ||
            request->item_id_size() != 0 || request->data_size() != 0) return;
        context = server->prepared_txns_.TakeForCommit(*request);
        if (!context) {
            LOG(ERROR) << "Prepared Commit has no matching PREPARED context";
            return; // never fall back to legacy or pretend it committed
        }
    }
    const bool sample = server->OnlineCostActive() &&
        (!prepared || prepared_2pc::ParticipantReplies(context->request.protocol_version()));
    page_cost::CommitCostReply cost_reply(sample ? &server->page_cost_model_.online : nullptr,
                                         sample ? response->mutable_cost() : nullptr);
    uint64_t tx_id = request->transaction_id();
    assert(tx_id >= 0);
    uint64_t commit_ts = request->commit_ts();

    int item_size = prepared ? context->request.writes_size() : request->item_id_size();
    if (!prepared) assert(item_size == request->data_size());
    uint64_t tx_holder_ts = 0;   // 【修复】该事务在本参与者持有的锁的 owner ts
    for(int i = 0; i < item_size; i++){
        const auto& id = prepared ? context->request.writes(i).item_id() : request->item_id(i);
        table_id_t table_id = id.table_id();
        page_id_t page_id = id.page_no();
        assert(table_id < 10000);
        int slot_id = id.slot_id();
        const char* write_remote_data = prepared ? context->request.writes(i).value().data()
                                                 : request->data(i).data();

        CHECK(SYSTEM_MODE == 2 || SYSTEM_MODE == 4);
        Page* page = SYSTEM_MODE == 2
            ? server->local_fetch_x_page(table_id, page_id)
            : server->rpc_lazy_fetch_x_page(table_id, page_id, benchmark_stats::Commit);

        char* data = page->get_data();
        char *bitmap = data + sizeof(RmPageHdr) + OFFSET_PAGE_HDR;
        RmFileHdr::ptr file_hdr = server->get_file_hdr_cached(table_id);
        char *slots = bitmap + file_hdr->bitmap_size_;
        char* tuple = slots + slot_id * (file_hdr->record_size_ + sizeof(itemkey_t));

        itemkey_t* pri_key = (itemkey_t*)tuple;
        DataItem* item =  reinterpret_cast<DataItem*>(tuple + sizeof(itemkey_t));
        assert(item->lock == EXCLUSIVE_LOCKED);
        if (prepared) {
            CHECK(item->lock == EXCLUSIVE_LOCKED && item->timeStamp == request->start_ts() &&
                  item->txn_home_node == request->identity().coordinator_node() &&
                  item->lock_wait_record_node == server->get_node()->getNodeID());
            CHECK(*pri_key == context->request.writes(i).key());
        }
        // Fix: Use correct pointer arithmetic. request->data() contains ONLY value.
        memcpy((char*)item + sizeof(DataItem) , write_remote_data , file_hdr->record_size_ - sizeof(DataItem));

        // memcpy(item->value, write_remote_data, file_hdr->record_size_);
        item->mvcc.has_creator_stamp = 0;
        item->commitTimeStamp = commit_ts;
        tx_holder_ts = item->timeStamp;
        item->lock = UNLOCKED;

        // 同样的，这里也需要刷一个日志到存储层
        item->value = (uint8_t*)reinterpret_cast<char*>(item) + sizeof(DataItem);
        page->set_dirty(true);
        LLSN page_new_lsn = server->AddUpdateLog(tx_id , item , pri_key , {.page_no_ = page_id , .slot_no_ = slot_id} , (char*)item + sizeof(DataItem) , (RmPageHdr*)data , commit_ts);
        if (SYSTEM_MODE == 2){
            server->get_node()->getLocalPageLockTables(table_id)->GetLock(page_id)->set_newest_lsn(page_new_lsn);
            server->local_release_x_page(table_id, page_id);
        }else {
            server->rpc_lazy_release_x_page(table_id , page_id);
        }
    }
    // 本事务在本参与者的锁已全部释放，注销它的活跃身份（TIT）。
    if (tx_holder_ts != 0) server->txn_status()->FinishTx(tx_holder_ts);

    auto* commit_log = new BatchEndLogRecord(tx_id, server->get_node()->getNodeID(), tx_id);
    const int cost_phase = sample ? static_cast<int>(page_cost::LogPhase::Commit) : -1;
    global_commit_log_count++;
    if (prepared) {
        // Both baseline v1 and optimized v2 persisted the full write set in
        // Prepare. UPDATE records own copies and all handoffs are complete;
        // the end log remains queued without delaying the Commit response.
        server->AddMetadataLog(commit_log, cost_phase);
        server->prepared_txns_.Erase(context);
    } else {
        // Includes the single remote writer: retain its original durability.
        server->AppendLogAndWait(commit_log, benchmark_stats::CommitLog, cost_phase);
    }
    response->set_ok(true);
    response->set_latency_commit(0);

    // 添加模拟延迟
    if (NetworkLatency != 0)  usleep(NetworkLatency);
};

void TwoPCServiceImpl::Release(::google::protobuf::RpcController*,
                               const ::twopc_service::ReleaseRequest* request,
                               ::twopc_service::ReleaseResponse* response,
                               ::google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    response->set_ok(false);
    if (!request->has_mvcc()) return;
    server->HandleMvccRelease(request, response);
    if (NetworkLatency != 0) usleep(NetworkLatency);
}

void TwoPCServiceImpl::Abort(::google::protobuf::RpcController* controller,
                    const ::twopc_service::AbortRequest* request,
                    ::twopc_service::AbortResponse* response,
                    ::google::protobuf::Closure* done){
    brpc::ClosureGuard done_guard(done);
    uint64_t tx_id = request->transaction_id();

    if (server->IsMvccWorkload()) {
        if (!request->has_mvcc() || !mvcc_2pc::ValidContext(request->mvcc())) return;
        const auto context = mvcc_2pc::DecodeContext(request->mvcc());
        ReleaseRequest release;
        release.set_transaction_id(tx_id);
        release.set_start_ts((context.id.local << 8) | context.id.home);
        *release.mutable_mvcc() = request->mvcc();
        release.set_finish_only(true);
        *release.mutable_item_id() = request->item_id();
        ReleaseResponse released;
        server->HandleMvccRelease(&release, &released);
        response->set_ok(released.ok());
        return;
    }
    int item_size = request->item_id_size();
    uint64_t tx_holder_ts = 0;   // 【修复】该事务在本参与者持有的锁的 owner ts

    for(int i = 0; i < item_size; i++){
        table_id_t table_id = request->item_id(i).table_id();
        page_id_t page_id = request->item_id(i).page_no();
        int slot_id = request->item_id(i).slot_id();


        CHECK(SYSTEM_MODE == 2 || SYSTEM_MODE == 4);
        Page* page = SYSTEM_MODE == 2
            ? server->local_fetch_x_page(table_id, page_id)
            : server->rpc_lazy_fetch_x_page(table_id, page_id, benchmark_stats::Abort);

        char* data = page->get_data();
        char *bitmap = data + sizeof(RmPageHdr) + OFFSET_PAGE_HDR;

        RmFileHdr::ptr file_hdr = server->get_file_hdr_cached(table_id);
        char *slots = bitmap + file_hdr->bitmap_size_;
        char* tuple = slots + slot_id * (file_hdr->record_size_ + sizeof(itemkey_t));
        DataItem* item =  reinterpret_cast<DataItem*>(tuple + sizeof(itemkey_t));
        assert(item->lock == EXCLUSIVE_LOCKED);
        tx_holder_ts = item->timeStamp;
        item->lock = UNLOCKED;

        itemkey_t key = *reinterpret_cast<itemkey_t*>(tuple);
        item->value = (uint8_t*)reinterpret_cast<char*>(item) + sizeof(DataItem);
        page->set_dirty(true);
        LLSN page_new_lsn = server->AddUpdateLog(tx_id , item , &key , {.page_no_ = page_id , .slot_no_ = slot_id} , (char*)item + sizeof(DataItem) , (RmPageHdr*)data);

        if (SYSTEM_MODE == 2){
            server->get_node()->getLocalPageLockTables(table_id)->GetLock(page_id)->set_newest_lsn(page_new_lsn);
            server->local_release_x_page(table_id, page_id);
        }else {
            server->rpc_lazy_release_x_page(table_id , page_id);
        }
    }
    // abort 同样要在本参与者注销该事务的活跃身份（TIT）
    if (tx_holder_ts != 0) server->txn_status()->FinishTx(tx_holder_ts);

    // 将日志写入共享log_records
    BatchEndLogRecord* abort_log = new BatchEndLogRecord(tx_id, server->get_node()->getNodeID(), tx_id);
    server->AppendLogAndWait(abort_log, benchmark_stats::AbortLog);

    // 添加模拟延迟
    if (NetworkLatency != 0)  usleep(NetworkLatency);
};
};

// **************** participant MVCC helpers ****************
undo::RowImage ComputeServer::Read2pcVisibleRow(table_id_t table, const Rid& rid,
                                                 const mvcc::Snapshot& snapshot,
                                                 page_cost::StorageFetch* request_storage,
                                                 benchmark_stats::ExecutionTiming* timing) {
    using E = benchmark_stats::ExecutionTiming;
    const auto& reader = snapshot.context();
    const auto hdr = get_file_hdr_cached(table);
    std::optional<mvcc::TxnId> certified;
    for (;;) {
        auto* page = twopc_service::FetchPage(*this, table, rid.page_no_, false, benchmark_stats::Execute,
                                              reader.id.home != getNodeID(), nullptr, request_storage,
                                              timing ? &timing->read : nullptr);
        // The participant has no home timer. At home this nested scope
        // restores LocalRecord on retries as well as on normal return.
        E::Scope row_scope(timing, E::RowCopy);
        const auto key = twopc_service::KeyAt(page->get_data(), *hdr, rid.slot_no_);
        auto row = mvcc::CopyRow(page->get_data(), *hdr, twopc_service::Identify(table, rid, key));
        const auto* item = twopc_service::ItemAt(page->get_data(), *hdr, rid.slot_no_);
        std::optional<mvcc::TxnId> owner;
        if (item->lock == EXCLUSIVE_LOCKED) {
            CHECK(item->timeStamp && (item->timeStamp & 255) == item->txn_home_node);
            owner = mvcc::TxnId{item->txn_home_node, item->timeStamp >> 8};
        }
        if (timing) timing->Switch(E::Release, benchmark_stats::NowNs());
        twopc_service::ReleasePage(*this, table, rid.page_no_, false);
        if (timing) timing->Switch(E::ReadVisibility, benchmark_stats::NowNs());
        // Before Prepare has installed this row, the lock is the only trace of
        // its pending creator. Never wait for the creator while holding the page.
        if (owner && !(*owner == reader.id) && !(row.version.creator == *owner) && !(owner == certified)) {
            const auto status = Mvcc().ReadCreatorAt(*owner, reader.snapshot);
            CHECK(status);
            if (status->state == mvcc::State::Committed && status->commit_ts <= reader.snapshot) {
                certified = owner;
                continue;  // sample after its installs; it may have only locked this row
            }
        }
        return Mvcc().VisibleRow(snapshot, std::move(row));
    }
}

char* ComputeServer::Fetch2pcReadRow(table_id_t table_id, const Rid& rid, const mvcc::Context& context,
                                    bool* not_found, page_cost::StorageFetch* request_storage) {
    CHECK(IsMvccWorkload());
    auto& snapshots = Mvcc().Snapshots();
    const auto snapshot = context.id.home == getNodeID() ? snapshots.Local(context) : snapshots.RemoteRead(context);
    auto row = Read2pcVisibleRow(table_id, rid, snapshot, request_storage);
    *not_found = row.version.deleted;
    return twopc_service::EncodeRow(row, *get_file_hdr_cached(table_id));
}

char* ComputeServer::Fetch2pcWriteRow(table_id_t table_id, const Rid& rid, const mvcc::Context& context,
                                     tx_id_t tx_id, tx_id_t start_ts, node_id_t requester,
                                     uint64_t* holder_ts, node_id_t* holder_home, bool* conflict,
                                     itemkey_t* out_key, bool* full, const itemkey_t* locked_key, mvcc::WriteCheck* keyed_check,
                                    page_cost::TxnLockSample* sample, page_cost::StorageFetch* request_storage) {
    CHECK(IsMvccWorkload());
    const auto snapshot = Mvcc().Participant(context);
    using Manager = undo::Manager;
    const Manager::WriteAddress address = locked_key
        ? Manager::WriteAddress(Manager::LogicalKey{table_id, *locked_key})
        : Manager::WriteAddress(Manager::WriteSlot{table_id, rid.page_no_, rid.slot_no_});
    if (!Mvcc().Undo().AdmitNewWrite(context, address)) {
        if (full) *full = true;
        *conflict = true;
        return nullptr;
    }
    const auto hdr = get_file_hdr_cached(table_id);
    const auto self = node_->getNodeID();
    Page* page = twopc_service::FetchPage(*this, table_id, rid.page_no_, true, benchmark_stats::Execute, requester != getNodeID(),
                                           sample, request_storage);
    if (sample) sample->Resume();
    // A delegated writer may encounter a migrated MIX home lock after commit or abort.
    if (SYSTEM_MODE == 4 &&
        !ResolveFinishedWriter(table_id, rid, tx_id, start_ts, requester, page, nullptr, sample, request_storage)) {
        twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
        ++mvcc_lock_conflicts_;
        *conflict = true;
        return nullptr;
    }
    auto* item = twopc_service::ItemAt(page->get_data(), *hdr, rid.slot_no_);
    const auto key = twopc_service::KeyAt(page->get_data(), *hdr, rid.slot_no_);
    if (item->lock == UNLOCKED) {
        item->lock = EXCLUSIVE_LOCKED;
        item->timeStamp = start_ts;
        item->txn_home_node = (uint8_t)requester;
        item->lock_wait_record_node = (uint8_t)self;
        page->set_dirty(true);
        const LLSN lsn = AddLockLog(tx_id, table_id, rid, EXCLUSIVE_LOCKED,
            reinterpret_cast<RmPageHdr*>(page->get_data()), start_ts, requester, self);
        if (SYSTEM_MODE == 2)
            node_->getLocalPageLockTables(table_id)->GetLock(rid.page_no_)->set_newest_lsn(lsn);
        txn_status()->OnTxnBegin(start_ts);
    } else if (!(item->lock == EXCLUSIVE_LOCKED && item->timeStamp == start_ts &&
                 item->txn_home_node == requester)) {
        if (sample) sample->Finish(true);
        if (holder_ts != nullptr) *holder_ts = item->timeStamp;
        if (holder_home != nullptr) *holder_home = item->txn_home_node;
        twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
        ++mvcc_lock_conflicts_;
        *conflict = true;
        return nullptr;
    }
    if (sample) sample->Finish(false);
    auto row = mvcc::CopyRow(page->get_data(), *hdr, twopc_service::Identify(table_id, rid, key));
    twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
    if (out_key != nullptr) *out_key = key;
    if (locked_key) {
        CHECK(key == *locked_key && keyed_check);
        // Use only local publication evidence here. A cold status is checked at
        // the home on the original reply so moving the check cannot add an RPC.
        *keyed_check = Mvcc().CheckWriteRow(snapshot, row, true);
        CHECK(*keyed_check == mvcc::WriteCheck::Allowed || *keyed_check == mvcc::WriteCheck::NeedStatus ||
              *keyed_check == mvcc::WriteCheck::SnapshotConflict);
    }
    auto* bytes = locked_key && *keyed_check == mvcc::WriteCheck::SnapshotConflict
        ? nullptr : twopc_service::EncodeRow(row, *hdr);
    Mvcc().Undo().RememberLockedRow(context.id, address, std::move(row));
    return bytes;
}

// Called directly with the coordinator's frozen lazy install ledger. These
// physical rows can belong to any page partition. Their redo is already in our WAL.
void ComputeServer::PrepareInstalledMix(const twopc_service::PrepareRequest& request,
                                       twopc_service::PrepareResponse& response, LLSN home_install) {
    CHECK(home_install > 0);
    CHECK(SYSTEM_MODE == 4 && request.has_mvcc() && request.participant_node() == getNodeID() &&
          request.identity().coordinator_node() == getNodeID() && prepared_2pc::ValidRequest(request));
    bool inserted;
    auto entry = prepared_txns_.Begin(request, &inserted);
    if (!entry) return;
    if (inserted) {
        CHECK(mvcc_releases_.ExpectWriter(request.mvcc(), true));
        const auto context = mvcc_2pc::DecodeContext(request.mvcc());
        RunMvccGate(context.id, getNodeID(), "commit");
        auto lsn = AppendLogAndWait(new PreparedLogRecord(request, CompactPrepareLog() ? home_install : 0),
                                    benchmark_stats::PrepareLog,
                                    static_cast<int>(page_cost::LogPhase::Prepare));
        for (const auto& write : request.writes()) {
            const auto ref = undo::DecodeRef(write.undo());
            CHECK(!ref.empty() && ref.page.writer == getNodeID() && ref.lsn < lsn);
        }
        ++global_prepare_log_count;
        prepared_txns_.MarkPrepared(entry, lsn);
        RunMvccGate(context.id, getNodeID(), "prepare");
    }
    const auto lsn = prepared_txns_.PreparePrefix(entry);
    response.set_ok(lsn > 0);
    response.set_durable_lsn(lsn);
}

LLSN ComputeServer::Install2pcMvccWrite(const twopc_service::PreparedWrite& write,
                                        const mvcc::Context& context, tx_id_t start_ts,
                                        node_id_t coordinator, node_id_t participant,
                                        const std::string& value, bool deleted,
                                        const undo::Ref& undo, const undo::RowImage& before,
                                        const std::shared_ptr<LogFlushTiming>& timing,
                                        const std::optional<undo::ValueChange>& change) {
    const auto& item_id = write.item_id();
    const table_id_t table_id = item_id.table_id();
    const Rid rid{item_id.page_no(), item_id.slot_id()};
    const auto hdr = get_file_hdr_cached(table_id);
    CHECK(value.size() == size_t(hdr->record_size_ - sizeof(DataItem)));
    CHECK(undo.page.writer == uint32_t(participant));
    auto key = write.key();
    CHECK(before.id == twopc_service::Identify(table_id, rid, key));
    auto after = before;
    after.value = value;
    after.version = {context.id, false, deleted};
    after.previous = undo;

    Page* page = twopc_service::FetchPage(*this, table_id, rid.page_no_, true, benchmark_stats::Commit);
    auto* disk = mvcc::RowAt(page->get_data(), *hdr, before.id);
    twopc_service::CheckParticipantLock(disk, start_ts, coordinator, participant);
    const auto current = mvcc::CopyRow(*disk, before.id);
    CHECK(current.version.creator == before.version.creator &&
          current.version.initial == before.version.initial && current.version.deleted == before.version.deleted &&
          current.previous == before.previous && current.value == before.value)
        << "participant pre-image changed while holding the row lock";
    mvcc::InstallRow(*disk, after);
    page->set_dirty(true);
    const auto lsn = AddMvccUpdateLog(context.id.local, before, after,
        reinterpret_cast<RmPageHdr*>(page->get_data()), false, timing, change);
    CHECK(lsn > undo.lsn);
    twopc_service::RecordPageLsn(*this, table_id, rid.page_no_, lsn);
    twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
    return lsn;
}

void ComputeServer::HandleMvccGetDataItem(const twopc_service::GetDataItemRequest* request,
                                          twopc_service::GetDataItemResponse* response,
                                          table_id_t table_id, page_id_t page_id, int slot_id,
                                          bool lock) {
    const auto context = mvcc_2pc::DecodeContext(request->mvcc());
    // Home accounts for the entire RPC, even when a later lock check fails.
    page_cost::StorageFetch storage;
    auto* request_storage = request->hybrid_collect_epoch_id() ? &storage : nullptr;
    auto report_storage = [&] {
        if (!storage.count) return;
        response->set_storage_fetch_count(storage.count);
        response->set_storage_fetch_ns(storage.ns);
    };
    bool not_found = false;
    if (!lock) {
        char* row = Fetch2pcReadRow(table_id, Rid{page_id, slot_id}, context, &not_found, request_storage);
        report_storage();
        response->set_data(row, get_file_hdr_cached(table_id)->record_size_);
        delete[] row;
        response->set_not_found(not_found);
        return;
    }
    bool conflict = false, full = false;
    uint64_t holder_ts = 0;
    node_id_t holder_home = -1;
    const itemkey_t key = request->lookup_key();
    const bool by_key = request->lookup_case() == twopc_service::GetDataItemRequest::kLookupKey;
    auto check = mvcc::WriteCheck::Allowed;
    page_cost::TxnLockSample sample;
    char* row = Fetch2pcWriteRow(table_id, Rid{page_id, slot_id}, context,
                                 request->transaction_id(), request->start_ts(), request->requester_node(),
                                 &holder_ts, &holder_home, &conflict, nullptr, &full, by_key ? &key : nullptr, &check,
                                 request->hybrid_collect_epoch_id() ? &sample : nullptr, request_storage);
    report_storage();
    if (sample.measured) {
        auto* observation = response->mutable_txn_lock();
        observation->set_elapsed_ns(sample.elapsed_ns);
        observation->set_rejected(sample.rejected);
        observation->set_page_transferred(sample.transferred);
    }
    if (check == mvcc::WriteCheck::NeedStatus) response->set_needs_creator_status(true);
    if (row == nullptr) {
        if (check == mvcc::WriteCheck::SnapshotConflict) response->set_mvcc_conflict(true);
        response->set_abort(true);
        response->set_undo_full(full);
        response->set_holder_ts(holder_ts);
        response->set_txn_home_node((int32_t)holder_home);
        return;
    }
    response->set_data(row, get_file_hdr_cached(table_id)->record_size_);
    delete[] row;
}

void ComputeServer::HandleMvccCommit(const twopc_service::CommitRequest* request,
                                     twopc_service::CommitResponse* response, bool prepared) {
    const auto context = mvcc_2pc::DecodeContext(request->mvcc());
    CHECK(IsMvccWorkload());
    const auto participant = node_->getNodeID();
    if (request->transaction_id() != context.id.local ||
        request->start_ts() != ((context.id.local << 8) | context.id.home)) {
        response->set_ok(false);
        return;
    }
    if (prepared) {
        CHECK(request->has_identity() && prepared_2pc::ValidIdentity(request->identity()));
        CHECK(request->item_id_size() == 0 && request->data_size() == 0);
        std::shared_ptr<prepared_2pc::Context> entry = prepared_txns_.TakeForCommit(*request);
        if (!entry) { response->set_ok(false); return; }
        CHECK(entry->request.has_mvcc() &&
              mvcc_2pc::SameContext(entry->request.mvcc(), request->mvcc()));
        {
            std::lock_guard<bthread::Mutex> guard(entry->mutex);
            if (entry->state == prepared_2pc::Context::APPLIED) {
                response->set_ok(true);
                response->set_durable_lsn(entry->applied_lsn);
                response->set_installed(true);
                return;
            }
        }
        LLSN last_install = 0;
        auto timing = std::make_shared<LogFlushTiming>();
        for (int i = 0; i < entry->request.writes_size(); ++i) {
            const auto& write = entry->request.writes(i);
            const auto ref = undo::DecodeRef(write.undo());
            CHECK(!ref.empty()) << "prepared write lacks its pre-image undo reference";
            // Separate legacy Commit uses the pre-image actually recorded at Prepare.
            const auto& id = write.item_id();
            const auto record = Mvcc().Undo().Read(ref,
                twopc_service::Identify(id.table_id(), Rid{id.page_no(), id.slot_id()}, write.key()));
            CHECK(!record.delta);
            last_install = Install2pcMvccWrite(write, context, request->start_ts(),
                                request->identity().coordinator_node(), participant,
                                write.value(), write.deleted(), ref, record.old, i + 1 == entry->request.writes_size() ? timing : nullptr);
        }
        RunMvccGate(context.id, participant, "commit");
        CHECK(last_install > entry->prepare_lsn);
        wait_log_flush(last_install, benchmark_stats::CommitLog, timing);
        prepared_txns_.MarkApplied(entry, last_install);
        response->set_ok(true);
        response->set_durable_lsn(last_install);
        response->set_installed(true);
        return;
    }
    const bool stamped = request->kind() == twopc_service::CommitRequest::REMOTE_SINGLE;
    if (request->has_identity() || (stamped && (participant == context.id.home ||
            request->commit_ts() <= context.snapshot || request->commit_ts() == UINT64_MAX))) {
        response->set_ok(false);
        return;
    }
    std::shared_ptr<prepared_2pc::Single> pending;
    auto timing = stamped ? nullptr : std::make_shared<LogFlushTiming>();
    auto durable = InstallSingleMvccWrites(*request, context, pending, timing);
    if (pending) {
        if (stamped) {
            const auto install = durable;
            auto* decision = new RemoteSingleCommitLogRecord(participant, context.id.home, context.id.local,
                                                             request->commit_ts(), install);
            durable = AppendLogAndWait(decision, benchmark_stats::CommitLog);
            CHECK(durable > install);
            ++global_commit_log_count;
        } else {
            // An older coordinator records its own decision after this ACK.
            wait_log_flush(durable, benchmark_stats::CommitLog, timing);
        }
        single_writes_.Applied(pending, durable);
        if (stamped) RunMvccGate(context.id, participant, "remote_decision_durable");
    }
    response->set_ok(durable != 0);
    response->set_durable_lsn(durable);
    response->set_installed(durable != 0);
}

LLSN ComputeServer::InstallSingleMvccWrites(const twopc_service::CommitRequest& request,
                                            const mvcc::Context& context,
                                            std::shared_ptr<prepared_2pc::Single>& pending,
                                            const std::shared_ptr<LogFlushTiming>& timing) {
    CHECK(!pending && request.item_id_size() > 0);
    CHECK(request.deleted_size() == 0 || request.deleted_size() == request.item_id_size());
    CHECK(request.item_id_size() == request.data_size());
    bool inserted = false;
    auto single = single_writes_.Begin(request, &inserted);
    if (!single) return 0;
    if (!inserted) return single_writes_.WaitApplied(single);
    if (!mvcc_releases_.ExpectWriter(request.mvcc(), false)) {
        single_writes_.Reject(single);
        return 0;
    }
    const auto participant = getNodeID();
    LLSN last_install = 0;
    for (int i = 0; i < request.item_id_size(); ++i) {
        const auto& id = request.item_id(i);
        const bool deleted = request.deleted_size() != 0 && request.deleted(i);
        using Manager = undo::Manager;
        const Manager::WriteAddress address = request.keys_only()
            ? Manager::WriteAddress(Manager::LogicalKey{id.table_id(), id.key()})
            : Manager::WriteAddress(Manager::WriteSlot{id.table_id(), id.page_no(), id.slot_id()});
        const auto before = Mvcc().Undo().LockedRow(context.id, address);
        CHECK(before && !before->version.deleted);
        if (!request.keys_only()) {
            const auto snapshot = Mvcc().Participant(context);
            CHECK(Mvcc().WriteAllowed(snapshot, *before));
        }
        twopc_service::PreparedWrite write;
        auto* physical = write.mutable_item_id();
        physical->set_table_id(before->id.table);
        physical->set_page_no(before->id.page);
        physical->set_slot_id(before->id.slot);
        write.set_key(before->id.key);
        // Local and remote single writers both install this exact successor.
        std::optional<undo::ValueChange> change;
        const auto ref = Mvcc().Undo().Append(context.id, *before, request.data(i), &change);
        CHECK(!ref.empty()) << "single-writer install lost a reserved undo page";
        last_install = Install2pcMvccWrite(write, context, request.start_ts(), context.id.home, participant,
                            request.data(i), deleted, ref, *before,
                            i + 1 == request.item_id_size() ? timing : nullptr, change);
    }
    RunMvccGate(context.id, participant, "install");
    CHECK(last_install > 0);
    pending = std::move(single);
    return last_install;
}

void ComputeServer::HandleMvccRelease(const twopc_service::ReleaseRequest* request,
                                      twopc_service::ReleaseResponse* response) {
    const auto context = mvcc_2pc::DecodeContext(request->mvcc());
    const auto participant = node_->getNodeID();
    const bool finish_only = request->finish_only();
    if (request->transaction_id() != context.id.local ||
        request->start_ts() != ((context.id.local << 8) | context.id.home) ||
        request->has_identity() != request->prepared() ||
        (request->aborted() && (!finish_only || request->commit_ts() || request->deferred_unlock())) ||
        (request->deferred_unlock() && SYSTEM_MODE != 4) ||
        (finish_only && (request->prepared() || (!request->deferred_unlock() && request->commit_ts() != 0)))) {
        response->set_ok(false);
        return;
    }
    if (!finish_only) {
        const bool applied = request->prepared() ? prepared_txns_.CanRelease(*request)
                                                 : single_writes_.CanRelease(*request);
        const auto status = Mvcc().LookupStatus(context.id);
        if (!applied || request->commit_ts() <= context.snapshot || !status ||
            status->state != mvcc::State::Committed || status->commit_ts != request->commit_ts()) {
            response->set_ok(false);
            return;
        }
    }
    bool owner;
    auto release = mvcc_releases_.Begin(*request, owner);
    if (!release) { response->set_ok(false); return; }
    if (!owner) { response->set_ok(true); return; }

    RunMvccGate(context.id, participant, "release");
    bool released_rows = false;
    auto unlock = [&](table_id_t table_id, const Rid& rid, itemkey_t key) {
        released_rows = true;
        if (request->aborted() && participant == context.id.home && UsesDeferredAbort()) {
            // Never pull a home row back for cleanup. Only unlock if it was
            // restored (or never modified) and this transaction still owns it.
            TryUnlockAbortedRow(twopc_service::Identify(table_id, rid, key), request->start_ts());
            return;
        }
        if (request->deferred_unlock()) {
            TryCleanCommittedRecord(table_id, rid, key, context.id.local, request->start_ts(),
                                    request->commit_ts(), context.id.home);
            return;
        }
        const auto hdr = get_file_hdr_cached(table_id);
        // Release cleans existing locks; it is not a page-reuse demand sample.
        const auto phase = request->aborted() ? benchmark_stats::Abort : benchmark_stats::Commit;
        Page* page = twopc_service::FetchPage(*this, table_id, rid.page_no_, true, phase);
        auto* item = twopc_service::ItemAt(page->get_data(), *hdr, rid.slot_no_);
        const bool still_ours = item->lock == EXCLUSIVE_LOCKED &&
            item->timeStamp == request->start_ts() &&
            item->txn_home_node == context.id.home &&
            item->lock_wait_record_node == participant;
        if (!still_ours && request->aborted()) {
            // A successor may have cleaned this lock after the home published ABORTED.
            twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
            return;
        }
        CHECK(still_ours) << "explicit Release lost its tuple";
        const bool installed = !item->mvcc.initial && item->mvcc.creator_home == context.id.home &&
                               item->mvcc.creator_local == context.id.local;
        const auto row_commit_ts = installed && !finish_only ? request->commit_ts() : 0;
        if (row_commit_ts) {
            item->commitTimeStamp = row_commit_ts;
            item->mvcc.has_creator_stamp = 1;
            if (SYSTEM_MODE == 4) item->version = row_commit_ts;
        }
        item->lock = UNLOCKED;
        auto key_bytes = twopc_service::KeyAt(page->get_data(), *hdr, rid.slot_no_);
        item->value = reinterpret_cast<uint8_t*>(item) + sizeof(DataItem);
        page->set_dirty(true);
        const auto lsn = AddUnlockLog(request->aborted() ? 0 : request->transaction_id(), *item, key_bytes, rid,
            reinterpret_cast<RmPageHdr*>(page->get_data()), request->start_ts(), row_commit_ts,
            SYSTEM_MODE == 4 && row_commit_ts != 0);
        twopc_service::RecordPageLsn(*this, table_id, rid.page_no_, lsn);
        twopc_service::ReleasePage(*this, table_id, rid.page_no_, true);
    };
    if (UsesKeyLedger(context.id.home, participant)) {
        CHECK(request->item_id().empty());
        for (const auto& entry : Mvcc().Undo().TakeLockedRows(context.id)) {
            if (!entry.second) continue; // admission succeeded but the row lock was denied
            const auto& id = entry.second->id;
            unlock(id.table, Rid{page_id_t(id.page), int(id.slot)}, id.key);
        }
    } else {
        for (const auto& id : request->item_id())
            unlock(id.table_id(), Rid{id.page_no(), id.slot_id()}, id.key());
    }
    if (participant != context.id.home && released_rows) {
        txn_status()->FinishTx(request->start_ts());
    }
    // The coordinator seals its own undo segment after the final acknowledgement.
    if (participant != context.id.home) Mvcc().FinishParticipant(context);
    mvcc_releases_.Complete(release);
    response->set_ok(true);
}

void ComputeServer::SetMvccGate(
        std::function<void(const mvcc::TxnId&, mvcc::NodeId, const char*)> gate) {
    std::lock_guard<std::mutex> guard(mvcc_gate_mutex_);
    mvcc_gate_ = std::move(gate);
    mvcc_gate_enabled_.store(bool(mvcc_gate_), std::memory_order_release);
}

void ComputeServer::RunMvccGate(const mvcc::TxnId& id, mvcc::NodeId participant, const char* phase) {
    if (!mvcc_gate_enabled_.load(std::memory_order_acquire)) return;
    std::function<void(const mvcc::TxnId&, mvcc::NodeId, const char*)> gate;
    {
        std::lock_guard<std::mutex> guard(mvcc_gate_mutex_);
        gate = mvcc_gate_;
    }
    if (gate) gate(id, participant, phase);
}

static std::atomic<int> fetch_cnt{0};

Page* ComputeServer::local_fetch_s_page(table_id_t table_id, page_id_t page_id){
    assert(is_partitioned_page(table_id , page_id , node_->getNodeID()));
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->LockShared();
    Page* page = node_->getBufferPool()->try_fetch_page({table_id, page_id});
    if (page == nullptr){
        LLSN page_newest_lsn = node_->local_page_lock_tables[table_id]->GetLock(page_id)->get_newest_lsn();
        // LOG(INFO) << "fetch S page from storage , table_id = " << table_id << " page_id = " << page_id << " newest lsn = " << page_newest_lsn;
        std::string data = rpc_fetch_page_from_storage_with_lsn(table_id , page_id , page_newest_lsn);
        page = put_page_into_buffer(table_id , page_id , data.c_str() , SYSTEM_MODE);
    } else {
        node_->fetch_from_local_cnt++;
    }
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockMtx();
    assert(page);
    assert(page->get_page_id().page_no == page_id && page->get_page_id().table_id == table_id);
    return page;
}

Page* ComputeServer::local_fetch_x_page(table_id_t table_id, page_id_t page_id){
#ifdef MVCC_CLUSTER_TEST
    if (table_id < 10000) RunMvccGate({}, getNodeID(), "main_fetch_x");
#endif
    assert(is_partitioned_page(table_id , page_id , node_->getNodeID()));
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->LockExclusive();
    Page* page = node_->getBufferPool()->try_fetch_page({table_id, page_id});
    if (page == nullptr){
        // std::string data = rpc_fetch_page_from_storage(table_id , page_id , true);
        LLSN newest_lsn = node_->local_page_lock_tables[table_id]->GetLock(page_id)->get_newest_lsn();
        // LOG(INFO) << "fetch X page from storage , table_id = " << table_id << " page_id = " << page_id << " newest lsn = " << newest_lsn;
        std::string data = rpc_fetch_page_from_storage_with_lsn(table_id , page_id , newest_lsn);
        page = put_page_into_buffer(table_id , page_id , data.c_str() , SYSTEM_MODE);
    } else {
        node_->fetch_from_local_cnt++;
    }
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockMtx();
    assert(page);
    assert(page->get_page_id().page_no == page_id && page->get_page_id().table_id == table_id);
    return page;
}

void ComputeServer::local_release_s_page(table_id_t table_id, page_id_t page_id){
    // LOG(INFO) << "Release S , table_id = " << table_id << " page_id = " << page_id;
    int lock = node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockShared();
    if (lock == 0){
        node_->getBufferPool()->unpin_page({table_id, page_id});
    }
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockMtx();
    // LOG(INFO) << "Release S Over , table_id = " << table_id << " page_id = " << page_id;
    return;
}

void ComputeServer::local_release_x_page(table_id_t table_id, page_id_t page_id){
    // LOG(INFO) << "Release X , table_id = " << table_id << " page_id = " << page_id;
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockExclusive();
    node_->getBufferPool()->unpin_page({table_id, page_id});
    node_->local_page_lock_tables[table_id]->GetLock(page_id)->UnlockMtx();
    // LOG(INFO) << "Release X Over , table_id = " << table_id << " page_id = " << page_id;
    return;
}
