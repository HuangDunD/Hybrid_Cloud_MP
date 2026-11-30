#include "server.h"

#include "thread"
#include "atomic"
#include <iomanip>

// static std::vector<int> page_cnt(10000 , 0);



// BLink 的多节点索引同步走的也是 lazy ，不需要统计，这个 need_to_record 就是用来隔离 BLink 的
Page* ComputeServer::rpc_lazy_fetch_s_page(table_id_t table_id, page_id_t page_id, benchmark_stats::Stage phase) {
    assert(node_->lazy_local_page_lock_tables[table_id] != nullptr);
    bool need_to_record = (table_id < 10000);
    const bool cost_sample = need_to_record && CostModelActive();
    const auto cost_start = cost_sample ? page_cost::PageCostModel::NowNs() : 0;
    const auto cost_state = need_to_record
        ? node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->SnapshotForCost(false)
        : LRLocalPageLock::CostSnapshot{true, false};
    if (need_to_record){
        this->node_->fetch_allpage_cnt++;
        // LOG(INFO) << "fetching S Page " << "table_id = " << table_id << " page_id = " << page_id;
    }
    Page *page = nullptr;
    // 先在本地进行加锁，这一步同时确保对于单个页面，主节点只有一个页面会在竞争这个页面所有权
    const auto access_start = need_to_record ? benchmark_stats::NowNs() : 0;
    auto access_path = benchmark_stats::LocalReady;
    LRLocalPageLock::PushStats push_stats;
    bool lock_remote = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->LockShared();
    const auto local_lock_done = need_to_record ? benchmark_stats::NowNs() : 0;
    // 如果本地加锁成功，说明页面所有权在我身上，页面也一定在缓冲区里，直接去拿即可
    if (!lock_remote){
        if (need_to_record){
            node_->fetch_from_local_cnt++;
        }
        // 一定在缓冲池里
        page = node_->getBufferPool(table_id)->fetch_page({table_id, page_id});
    } else {
        std::chrono::time_point<std::chrono::high_resolution_clock> start_time;
        // 在远程加锁
        if (need_to_record){
            start_time = std::chrono::high_resolution_clock::now();
            node_->lock_remote_cnt++;
            ownership_transfer_count++;   
        }
        
        page_table_service::PSLockRequest request;
        page_table_service::PSLockResponse* response = new page_table_service::PSLockResponse();
        page_table_service::PageID *page_id_pb = new page_table_service::PageID();
        page_id_pb->set_page_no(page_id);
        page_id_pb->set_table_id(table_id);
        request.set_allocated_page_id(page_id_pb);
        request.set_node_id(node_->node_id);
        node_id_t page_belong_node = get_node_id_by_page_id(table_id , page_id);
        if (table_id == UNDO_TABLE_ID) {
            ++undo_permission_transfers_;
            if (page_belong_node != node_->node_id) ++undo_remote_fetches_;
        }
        if(page_belong_node == node_->node_id) {
            if (table_id < 10000){
              // LOG(INFO) << "LRPSLock , LocalCall " << "table_id = " << table_id << " page_id = " << page_id;
            }
            this->page_table_service_impl_->LRPSLock_Localcall(&request, response);
        } else {
            brpc::Controller cntl;
            brpc::Channel* page_table_channel =  this->nodes_channel + page_belong_node;
            assert(page_table_channel);
            page_table_service::PageTableService_Stub pagetable_stub(page_table_channel);
            if (table_id < 10000){
              // LOG(INFO) << "LRPSLock , RemoteCall " << "table_id = " << table_id << " page_id = " << page_id << " node_id = " << page_belong_node;
            }
            pagetable_stub.LRPSLock(&cntl, &request, response, NULL);
            if(cntl.Failed()){
                LOG(ERROR) << "RPC Error: " << cntl.ErrorText();
                LOG(ERROR) << "Fail to lock page " << page_id << " in remote page table";
                assert(false);
            }
        }


        if (response->need_storage_fetch()) access_path = benchmark_stats::StoragePage;
        else if (response->newest_node() == -1) access_path = benchmark_stats::LocalUpgrade;
        else if (page_belong_node == node_->node_id) access_path = benchmark_stats::LocalManager;
        else if (response->newest_node() == page_belong_node) access_path = benchmark_stats::OwnerManager;
        else access_path = benchmark_stats::ForwardedPage;
        bool need_storage = response->need_storage_fetch();
        // 如果不需要等待远程释放锁，也就是可以立刻获得锁，此时在远程已经加锁成功了
        // 只有两种情况不需要等待：
        // 1. 别的节点是读锁，我也加了个读锁，可以立刻拿到锁
        // 2. 没有节点持有页面所有权，我直接去存储拿
        if(!response->wait_lock_release()){

            // 会走到这里，说明可以立刻获得锁的所有权
            node_id_t valid_node = response->newest_node();
            // 如果需要去存储里面拿
            if (need_storage){
                std::string data;
                if (PageUsesWal(table_id)){
                    LLSN lsn = response->lsn();
                    assert(lsn != (LLSN)-1);
                    data = rpc_fetch_page_from_storage_with_lsn(table_id , page_id , lsn);
                }else {
                    data = rpc_fetch_page_from_storage(table_id , page_id);
                }
                page = put_page_into_buffer(table_id , page_id , data.c_str() , 1);
            } else if(valid_node != -1){    
                double wait_time = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->TryGetPushData(table_id, &push_stats);

                if (need_to_record){
                    global_wait_log_flush_push_page_time_ns.fetch_add((int64_t)(wait_time * 1000000000.0));
                    node_->fetch_from_remote_cnt++;
                }
 
                page = node_->fetch_page(table_id , page_id);
            } else {
                // 对于读锁来说，不会走到这里
                assert(false);
            }
        } else{
            // 等待加锁成功, 远程节点会主动把最新的页面数据推送过来
            double wait_push_time = 0.0;
            bool need_wait = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->TryRemoteLockSuccess(table_id, &wait_push_time, &push_stats);
            // Pending acquisitions are classified after the actual sender is known.
            access_path = !need_wait ? benchmark_stats::LocalUpgrade
                : page_belong_node == node_->node_id ? benchmark_stats::LocalManager
                : push_stats.source_node == page_belong_node ? benchmark_stats::OwnerManager
                : benchmark_stats::ForwardedPage;
            if (need_to_record) {
                global_wait_log_flush_push_page_time_ns.fetch_add((int64_t)(wait_push_time * 1000000000.0));
            }

            // 需要检查一下是否需要向同一批次获得锁的节点发送PushPage
            std::list<node_id_t> push_list = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->getPushList();
            while (!push_list.empty()){
                // 最后一个参数随便设置，因为本就不会等待
                PushPageToOther(table_id , page_id , push_list.back() , true , false , 1);
                push_list.pop_back();
            }
            if (need_to_record){
                node_->fetch_from_remote_cnt++;
            }

            page = node_->fetch_page(table_id , page_id);
            

            // update_m.lock();
            // tx_update_time += wait_push_time;
            // update_m.unlock();
        }
        //! lock remote ok and unlatch local
        node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->LockRemoteOK(node_->node_id, response->hold_epoch());
        delete response;
        if (need_to_record){
            auto end_time = std::chrono::high_resolution_clock::now();
            auto duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
            assert(duration_ns > 0);
            ownership_transfer_time_total.fetch_add(duration_ns);
        }
    }
    assert(page);
    assert(page->get_page_id().page_no == page_id && page->get_page_id().table_id == table_id);

    if (need_to_record){
      // LOG(INFO) << "Fetch S Page Over , table_id = " << table_id << " page_id = " << page_id;
    }

    // Reuse counts ordinary fetches; optional commit cleanup is not demand.
    if (need_to_record) {
        const auto elapsed = benchmark_stats::NowNs() - access_start;
        benchmark_stats::page_access[phase][access_path].Add(
            elapsed, local_lock_done - access_start, push_stats.log_wait_ns);
        if (page_id > 0)
            node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->RecordHoldAccess(
                false, lock_remote ? elapsed : 0, phase != benchmark_stats::Commit);
        if (phase != benchmark_stats::Commit)
            node_->page_cost_stats_.RecordLazy(table_id, page_id, page_cost::Kind::Read, lock_remote,
                elapsed, local_lock_done - access_start, push_stats.log_wait_ns);
    }
    if (cost_sample && (!cost_state.usable || lock_remote)) {
        page_cost_model_.Observe({table_id, page_id, page_cost::Kind::Read},
                                 (page_cost::PageCostModel::NowNs() - cost_start) / 1e6);
    }
    return page;
}

Page* ComputeServer::rpc_lazy_fetch_x_page(table_id_t table_id, page_id_t page_id, benchmark_stats::Stage phase, bool create_undo) {
#ifdef MVCC_CLUSTER_TEST
    if (table_id < 10000) RunMvccGate({}, getNodeID(), "main_fetch_x");
#endif
    CHECK(!create_undo || table_id == UNDO_TABLE_ID);
    assert(node_->lazy_local_page_lock_tables[table_id] != nullptr);
    bool need_to_record = (table_id < 10000);
    const bool cost_sample = need_to_record && CostModelActive();
    const auto cost_start = cost_sample ? page_cost::PageCostModel::NowNs() : 0;
    const auto cost_state = need_to_record
        ? node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->SnapshotForCost(true)
        : LRLocalPageLock::CostSnapshot{true, false};
    if (need_to_record){
        this->node_->fetch_allpage_cnt++;
        // LOG(INFO) << "Fetch X Page , table_id = " << table_id << " page_id = " << page_id;
    }

    Page *page = nullptr;
    // 先在本地进行加锁
    const auto access_start = need_to_record ? benchmark_stats::NowNs() : 0;
    auto access_path = benchmark_stats::LocalReady;
    LRLocalPageLock::PushStats push_stats;
    bool lock_remote = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->LockExclusive();
    const auto local_lock_done = need_to_record ? benchmark_stats::NowNs() : 0;
    
    if (!lock_remote){
        CHECK(!create_undo) << "undo page identity reused";
        if (need_to_record){
            node_->fetch_from_local_cnt++;
        }
        page = node_->fetch_page(table_id , page_id);
    }else if(lock_remote){
        std::chrono::time_point<std::chrono::high_resolution_clock> start_time;
        if (need_to_record){
            start_time = std::chrono::high_resolution_clock::now();
            node_->lock_remote_cnt++;
            ownership_transfer_count++;
        }
        brpc::Controller cntl;
        page_table_service::PXLockRequest request;
        page_table_service::PXLockResponse* response = new page_table_service::PXLockResponse();
        page_table_service::PageID* page_id_pb = new page_table_service::PageID();
        page_id_pb->set_page_no(page_id);
        page_id_pb->set_table_id(table_id);
        request.set_allocated_page_id(page_id_pb);
        request.set_node_id(node_->node_id);
        node_id_t page_belong_node = get_node_id_by_page_id(table_id , page_id);
        if (table_id == UNDO_TABLE_ID) {
            ++undo_permission_transfers_;
            if (page_belong_node != node_->node_id) ++undo_remote_fetches_;
        }
        if( page_belong_node == node_->node_id) {
            // 如果是本地节点, 则直接调用
            if (table_id < 10000){
              // LOG(INFO) << "LRPXLock , LocalCall " << "table_id = " << table_id << " page_id = " << page_id;
            }
            this->page_table_service_impl_->LRPXLock_Localcall(&request, response);
        } else{
            // 如果是远程节点, 则通过RPC调用
            brpc::Channel* page_table_channel =  this->nodes_channel + page_belong_node;
            page_table_service::PageTableService_Stub pagetable_stub(page_table_channel);
            if (table_id < 10000){
              // LOG(INFO) << "LRPXLock , RemoteCall " << "table_id = " << table_id << " page_id = " << page_id << " node_id = " << page_belong_node;
            }
            pagetable_stub.LRPXLock(&cntl, &request, response, NULL);
            if(cntl.Failed()){
                LOG(ERROR) << "RPC Error: " << cntl.ErrorText();
                LOG(ERROR) << "Fail to lock page " << page_id << " in remote page table";
                assert(false);
            }
        }

        if (response->need_storage_fetch()) access_path = benchmark_stats::StoragePage;
        else if (response->newest_node() == -1) access_path = benchmark_stats::LocalUpgrade;
        else if (page_belong_node == node_->node_id) access_path = benchmark_stats::LocalManager;
        else if (response->newest_node() == page_belong_node) access_path = benchmark_stats::OwnerManager;
        else access_path = benchmark_stats::ForwardedPage;
        bool need_fetch_from_storage = response->need_storage_fetch();
        CHECK(!create_undo || (need_fetch_from_storage && !response->wait_lock_release()));

        /*
         * 捋一捋，有几种情况不需要等待：
         * 1. 现在是读锁，只有本节点持有读锁，且这个请求是这个节点发出的写锁
         * 2. 没人持有锁
         * 3. 我持有读锁，并且目前只有我这个节点持有读锁，然后我想升级为写锁，这种情况可以直接同意加写锁
         **/
        if(!response->wait_lock_release()){
            node_id_t valid_node = response->newest_node();
            // 如果valid是false, 则需要去远程取这个数据页
            if (need_fetch_from_storage){
                LLSN lsn = response->lsn();
                assert(lsn != (LLSN)-1);
                std::string data;
                if (create_undo) {
                    CHECK(lsn == 0) << "new undo page already has a WAL history";
                    data.assign(PAGE_SIZE, '\0');
                } else if (PageUsesWal(table_id)) {
                    data = rpc_fetch_page_from_storage_with_lsn(table_id, page_id, lsn);
                } else {
                    data = rpc_fetch_page_from_storage(table_id, page_id);
                }

                page = put_page_into_buffer(table_id , page_id , data.c_str() , 1);
            } else if(valid_node != -1){
                // 等待持有锁的节点把数据给推送过来
                double wait_time = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->TryGetPushData(table_id, &push_stats);
                if (need_to_record) {
                    global_wait_log_flush_push_page_time_ns.fetch_add((int64_t)(wait_time * 1000000000.0));
                }
                page = node_->fetch_page(table_id , page_id);


                if (need_to_record){
                    node_->fetch_from_remote_cnt++;
                }
            }else if (valid_node == -1) {
                // 有一种情况可能走到这里：之前已经有 S 锁，然后想升级为 X 锁，远程直接同意了
                // 这里需要注意，如果本地的 S 锁还没在远程释放的话，即使向远程申请 X 锁，也不会立刻同意，需要在 UnLock 里处理这个逻辑
                if (need_to_record){
                    node_->fetch_from_local_cnt++;
                }
                page = node_->fetch_page(table_id , page_id);
            }else {
                assert(false);
            }
        } else{
            if (table_id < 10000){
              // LOG(INFO) << "Waiting For Lock And Push , table_id = " << table_id << " page_id = " << page_id;
            }
            // 等待加锁成功, 远程节点会主动把最新的页面数据推送过来
            double wait_push_time = 0.0;
            bool need_wait = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->TryRemoteLockSuccess(table_id, &wait_push_time, &push_stats);
            // Pending acquisitions are classified after the actual sender is known.
            access_path = !need_wait ? benchmark_stats::LocalUpgrade
                : page_belong_node == node_->node_id ? benchmark_stats::LocalManager
                : push_stats.source_node == page_belong_node ? benchmark_stats::OwnerManager
                : benchmark_stats::ForwardedPage;
            if (need_to_record) {
                global_wait_log_flush_push_page_time_ns.fetch_add((int64_t)(wait_push_time * 1000000000.0));
            }

            // 需要检查一下是否需要向同一批次获得锁的节点发送PushPage
            std::list<node_id_t> push_list = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->getPushList();
            while (!push_list.empty()){
                // 这里其实不会发生，因为我拿的是写，不会有人和我同意一轮传输
                assert(false);
                PushPageToOther(table_id , page_id , push_list.back() , true , false , 0);
                push_list.pop_back();
            }
            if (need_to_record){
                node_->fetch_from_remote_cnt++;
            }

            

            // 定位到问题了，在TryRemoteLockSuccess 的时候，会执行到 Pending ，然后把页面给删了
            page = node_->fetch_page(table_id , page_id);
            
            // update_m.lock();
            // tx_update_time += wait_push_time;
            // update_m.unlock();
        }
        node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->LockRemoteOK(node_->node_id, response->hold_epoch());
        if (need_to_record){
            auto end_time = std::chrono::high_resolution_clock::now();
            auto duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
            assert(duration_ns > 0);
            ownership_transfer_time_total.fetch_add(duration_ns);
        }
        delete response;
    }
    assert(page);
    assert(page->get_page_id().page_no == page_id && page->get_page_id().table_id == table_id);

    if (table_id < 10000){
      // LOG(INFO) << "Fetch X Page Over , table_id = " << table_id << " page_id = " << page_id;
    }

    // Reuse counts ordinary fetches; optional commit cleanup is not demand.
    if (need_to_record) {
        const auto elapsed = benchmark_stats::NowNs() - access_start;
        benchmark_stats::page_access[phase][access_path].Add(
            elapsed, local_lock_done - access_start, push_stats.log_wait_ns);
        if (page_id > 0)
            node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->RecordHoldAccess(
                true, lock_remote ? elapsed : 0, phase != benchmark_stats::Commit);
        if (phase != benchmark_stats::Commit)
            node_->page_cost_stats_.RecordLazy(table_id, page_id, cost_state.upgrade ? page_cost::Kind::Upgrade : page_cost::Kind::Write, lock_remote,
                elapsed, local_lock_done - access_start, push_stats.log_wait_ns);
    }
    if (cost_sample && (!cost_state.usable || lock_remote)) {
        page_cost_model_.Observe({table_id, page_id, cost_state.upgrade ? page_cost::Kind::Upgrade
                                                                      : page_cost::Kind::Write},
                                 (page_cost::PageCostModel::NowNs() - cost_start) / 1e6);
    }
    return page;
}

void ComputeServer::rpc_lazy_release_s_page(table_id_t table_id, page_id_t page_id) {
    if (table_id < 10000){
      // LOG(INFO) << "Release S , table_id = " << table_id << " page_id = " << page_id;
    }
    LRLocalPageLock *lr_lock = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id);
    auto [unlock_remote, need_unpin] = lr_lock->tryUnlockShared();

    // 对于 S 锁来说，这里无论是否 immediate release，都需要去检查 DestNodeIDNoBlock 并推送
    // 比如我现在本地两个 s 锁，放掉一个的时候，判断还不能立刻释放，但是可以推送页面了
    if (lr_lock->getDestNodeIDNoBlock() != INVALID_NODE_ID){
        if (table_id < 10000){
            PushPageToOther(table_id , page_id , lr_lock->getDestNodeIDNoBlock() , true , false , 1);
        }else {
            PushPageToOther(table_id , page_id , lr_lock->getDestNodeIDNoBlock() , true , false , 0);
        }
        // 用完记得重新设置为 -1，防止下一轮误判了
        lr_lock->setDestNodeIDNoBlock(INVALID_NODE_ID);
    }

    if (unlock_remote == 0) {
        // 在这里 unpin，如果在后面 unpin 有 bug，可能 lock 减为 0 的时候会被 Replacer 锁定
        if (need_unpin){
            node_->getBufferPool(table_id)->unpin_page({table_id, page_id});
        }
        lr_lock->UnlockShared();
        lr_lock->UnlockMtx();
        if (table_id < 10000){
            // LOG(INFO) << "Lazy Release S page , table_id = " << table_id << " page_id = " << page_id;
        }
        return;
    }
    
    lr_lock->UnlockShared();
    // 如果需要推送数据，先把数据页给推出去
    
    // rpc release page 
    // page_table_service::PageTableService_Stub pagetable_stub(get_pagetable_channel());
    page_table_service::PAnyUnLockRequest request;
    page_table_service::PAnyUnLockResponse* response = new page_table_service::PAnyUnLockResponse();
    page_table_service::PageID* page_id_pb = new page_table_service::PageID();
    page_id_pb->set_page_no(page_id);
    page_id_pb->set_table_id(table_id);
    request.set_allocated_page_id(page_id_pb);
    request.set_node_id(node_->node_id);
    if (table_id < 10000 && page_id > 0)
        *request.mutable_hold_stats() = lr_lock->HoldStatsNoLock();

    node_id_t page_belong_node = get_node_id_by_page_id(table_id , page_id);
    if( page_belong_node == node_->node_id) {
        // 如果是本地节点, 则直接调用
        this->page_table_service_impl_->LRPAnyUnLock_Localcall(&request, response);
    }
    else{
        // 如果是远程节点, 则通过RPC调用    
        brpc::Channel* page_table_channel =  this->nodes_channel + page_belong_node;
        page_table_service::PageTableService_Stub pagetable_stub(page_table_channel);
        brpc::Controller cntl;
        pagetable_stub.LRPAnyUnLock(&cntl, &request, response, NULL);
        if(cntl.Failed()){
                LOG(ERROR) << "RPC Error: " << cntl.ErrorText();
            LOG(ERROR) << "Fail to unlock page " << page_id << " in remote page table";
        }
    }

    if (table_id < 10000) {
        // LOG(INFO) << "Immediate Release S page , table_id = " << table_id << " page_id = " << page_id << " node_id = " << node_->getNodeID();
    }
    node_->getBufferPool(table_id)->releaseBufferPage(table_id , page_id);
    lr_lock->UnlockRemoteOK();
    delete response;
}

void ComputeServer::rpc_lazy_release_x_page(table_id_t table_id, page_id_t page_id) {
    if (table_id < 10000){
        // LOG(INFO) << "Release X Page , table_id = " << table_id << " page_id = " << page_id;
    }
    int unlock_remote = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->tryUnlockExclusive();
    LRLocalPageLock *lr_lock = node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id);
    if (unlock_remote == 0){
        // 对于x 锁来说，由于同一时间单节点只能持有一个，因此放锁的时候，如果不需要等待，dest_node_id 一定是 -1
        assert(lr_lock->getDestNodeIDNoBlock() == INVALID_PAGE_ID);
        assert(lr_lock->getLock() == EXCLUSIVE_LOCKED);
        // 对于写锁来说，一定是需要 unpin 的
        node_->getBufferPool(table_id)->unpin_page({table_id, page_id});
        node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->UnlockExclusive();
        node_->lazy_local_page_lock_tables[table_id]->GetLock(page_id)->UnlockMtx();

        if (table_id < 10000){
            // LOG(INFO) << "Lazy Release X Page , table_id = " << table_id << " page_id = " << page_id;
        }
        return ;   
    }

    if (lr_lock->getDestNodeIDNoBlock() != INVALID_NODE_ID){
        // 释放 X 锁，需要把页面给刷下去
        // B+ 树不需要等待
        if (table_id < 10000){
            PushPageToOther(table_id , page_id , lr_lock->getDestNodeIDNoBlock() , true , false , 1);
        }else {
            PushPageToOther(table_id , page_id , lr_lock->getDestNodeIDNoBlock() , true , false , 0);
        }
        lr_lock->setDestNodeIDNoBlock(INVALID_NODE_ID);
    }

    lr_lock->UnlockExclusive();

    assert(unlock_remote == 2); 
    // page_table_service::PageTableService_Stub pagetable_stub(get_pagetable_channel());
    page_table_service::PAnyUnLockRequest unlock_request;
    page_table_service::PAnyUnLockResponse* unlock_response = new page_table_service::PAnyUnLockResponse();
    page_table_service::PageID* page_id_pb = new page_table_service::PageID();
    page_id_pb->set_page_no(page_id);
    page_id_pb->set_table_id(table_id);
    unlock_request.set_allocated_page_id(page_id_pb);
    unlock_request.set_node_id(node_->node_id);
    if (table_id < 10000 && page_id > 0)
        *unlock_request.mutable_hold_stats() = lr_lock->HoldStatsNoLock();

    node_id_t page_belong_node = get_node_id_by_page_id(table_id , page_id);
    if( page_belong_node == node_->node_id) {
        // 如果是本地节点, 则直接调用
        this->page_table_service_impl_->LRPAnyUnLock_Localcall(&unlock_request, unlock_response);
    }
    else{
        // 如果是远程节点, 则通过RPC调用
        brpc::Channel* page_table_channel =  this->nodes_channel + page_belong_node;
        page_table_service::PageTableService_Stub pagetable_stub(page_table_channel);
        brpc::Controller cntl;
        pagetable_stub.LRPAnyUnLock(&cntl, &unlock_request, unlock_response, NULL);
        if(cntl.Failed()){
                LOG(ERROR) << "RPC Error: " << cntl.ErrorText();
            LOG(ERROR) << "Fail to unlock page " << page_id << " in remote page table";
        }
    }

    // 不需要写回到存储层，能到这里的，说明页面肯定会发给别人
    // 释放掉自己的缓冲区
    if (table_id < 10000){
        // LOG(INFO) << "Immediate Release X Page , table_id = " << table_id << " page_id = " << page_id << " node_id = " << node_->getNodeID();
    }
    node_->getBufferPool(table_id)->releaseBufferPage(table_id , page_id);
    lr_lock->UnlockRemoteOK();

    // delete response;
    delete unlock_response;

    return;
}

// 这里用异步的方法实现释放所有数据页
void ComputeServer::rpc_lazy_release_all_page_async() {
    assert(false);
}

// 这里用异步的方法实现释放所有数据页
void ComputeServer::rpc_lazy_release_all_page_async_new() {
    assert(false);
}
