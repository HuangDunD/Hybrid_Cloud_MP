#pragma once
#include "common.h"
#include "config.h"
#include "compute_node/page_cost_stats.h"
#include "remote_page_table/remote_page_table.pb.h"

#include <mutex>
#include <map>
#include <memory>
#include <algorithm>
#include <cassert>
#include <iostream>
#include <condition_variable>
#include <atomic>
#include <bthread/bthread.h>
#include <bthread/mutex.h>
#include <bthread/condition_variable.h>
#include <butil/logging.h>
#include <unistd.h>
#include "list"

#include "fiber/fiber.h"
#include "fiber/scheduler.h"
#include "fiber/thread.h"

// 这里是想要使用LRLocalPageLock来实现Lazy Release的功能
class LRLocalPageLock{
public:
    struct PushStats {
        node_id_t source_node = INVALID_NODE_ID;
        uint64_t log_wait_ns = 0;
    };
private:
    page_cost::PageCostStats* cost_stats_;
    int stats_table_id_;
    // Retain the completed sample until the existing unlock request has copied it.
    page_table_service::PageHoldStats hold_stats_;
    uint64_t hold_epoch_ = 0; // Supplied by GPLM, not a node-local sequence.
    bool hold_active_ = false;
    void EndHoldNoLock() {
        if (cost_stats_) cost_stats_->EndHold(stats_table_id_, page_id);
        hold_active_ = false;
    }

    page_id_t page_id;          // 数据页id
    lock_t lock;                // 读写锁, 记录当前数据页的ref
    LockMode remote_mode;       // 这个计算节点申请的远程节点的锁模式
    bool is_pending = false;    // 是否正在pending
    bool is_granting = false;   // 是否正在授权
    bool success_return = false; // 成功加锁返回

    bool need_wait;         // 是否需要把等待被人把页面推送过来
    bool update_success = false; // 是否更新成功
    PushStats push_stats_; // Metadata for the current acquisition, protected by mutex.

    node_id_t dest_node_id; // 准备推送的数据页，由于 Pending 的时候说不定正在用这个数据页，所以在这里记录下来，留到 lazy_release 的时候再推送
    std::list<node_id_t> push_list; // 推送给本轮持有锁的节点列表
    bool is_evicting;   // 是否正在驱逐页面
    bool is_released;   // 表示是否真正释放释放所有权了(而不是lazyRelease赖着的)

private:
    bthread::Mutex mutex;    // 用于保护读写锁的互斥锁
    // Wait records live on the requesting stack. Both registration and removal
    // are serialized by the page mutex. A fiber always resumes on its own worker.
    struct Waiter {
        Scheduler* scheduler = Scheduler::GetThis();
        Fiber::ptr fiber;
        int thread = -1;
        bthread::ConditionVariable cv;
        Waiter* next = nullptr;
        bool write = false;
        bool remote = false;
        bool ready = false;

        void Wait(std::unique_lock<bthread::Mutex>& guard) {
            if (scheduler && Fiber::GetFiberID() && Fiber::GetThis().get() != Scheduler::GetMainFiber()) {
                fiber = Fiber::GetThis();
                thread = getThreadID();
                scheduler->ParkUntil(guard, [this] { return ready; });
            } else {
                cv.wait(guard, [this] { return ready; });
            }
            assert(ready);
        }

        void Wake() {
            ready = true;
            if (fiber) scheduler->schedule(fiber, thread);
            else cv.notify_one();
        }
    };
    Waiter* head_ = nullptr;
    Waiter* tail_ = nullptr;
    uint32_t queued_ = 0;
    // Number of requests already queued when the recall arrived. Freeze this
    // prefix so later arrivals cannot extend it; an upgrade must yield its old S.
    uint32_t before_recall_ = 0;
    unsigned handoffs_ = 0;
    Waiter* grant_event_ = nullptr;
    Waiter* data_event_ = nullptr;

    bool HasPermission(bool write) const {
        return write ? remote_mode == LockMode::EXCLUSIVE : remote_mode != LockMode::NONE;
    }

    bool RecallDue() const {
        return is_pending && (!before_recall_ || !HasPermission(head_->write));
    }

    bool Compatible(bool write) const {
        return write ? lock == 0 : lock != EXCLUSIVE_LOCKED;
    }

    bool Reserve(bool write) {
        const bool remote = !HasPermission(write);
        if (write) lock = EXCLUSIVE_LOCKED;
        else ++lock;
        is_granting = remote;
        return remote;
    }

    void Advance() {
        while (head_ && !handoffs_ && !is_granting && !is_evicting && !RecallDue() && Compatible(head_->write)) {
            Waiter* w = head_;
            head_ = w->next;
            if (!head_) tail_ = nullptr;
            --queued_;
            if (before_recall_) --before_recall_;
            w->remote = Reserve(w->write);
            w->Wake();
        }
    }

    bool Acquire(bool write) {
        std::unique_lock<bthread::Mutex> guard(mutex);
        if (!head_ && !handoffs_ && !is_pending && !is_granting && !is_evicting && Compatible(write)) {
            return Reserve(write);
        }
        Waiter w;
        w.write = write;
        if (tail_) tail_->next = &w;
        else head_ = &w;
        tail_ = &w;
        ++queued_;
        w.Wait(guard);
        return w.remote;
    }

    void Await(std::unique_lock<bthread::Mutex>& guard, bool ready, Waiter*& slot) {
        if (ready) return;
        assert(!slot);
        Waiter w;
        slot = &w;
        w.Wait(guard);
    }

    static void Signal(Waiter*& slot) {
        if (slot) {
            Waiter* w = slot;
            slot = nullptr;
            w->Wake();
        }
    }

public:
    // Called before Fetch returns, while its local page latch is still held.
    // Direct S->X upgrades preserve both the first acquisition cost and txn dedup.
    void RecordHoldAccess(bool write, uint64_t acquire_ns, bool count_access) {
        if (!hybrid::Local().Active()) return;
        std::lock_guard<bthread::Mutex> guard(mutex);
        const auto id = hybrid::Local().Active();
        if (!id) return;
        if (!hold_active_ || hold_stats_.hybrid_collect_epoch_id() != id) {
            hold_stats_.Clear();
            hold_active_ = true;
            hold_stats_.set_hybrid_collect_epoch_id(id);
            hold_stats_.set_table_id(stats_table_id_);
        }
        // Another local S reader may reach this counter just after LockRemoteOK,
        // before the acquiring reader. Let the acquiring reader fill in its cost.
        if (acquire_ns && !hold_stats_.acquire_ns()) hold_stats_.set_acquire_ns(acquire_ns);
        if (count_access) {
            if (write) hold_stats_.set_write_count(hold_stats_.write_count() + 1);
            else hold_stats_.set_read_count(hold_stats_.read_count() + 1);
        }
    }

    // Count each transaction once per GPLM epoch, including S release/rejoin.
    void RecordHoldTransaction(uint64_t& last_epoch) {
        if (!hybrid::Local().Active()) return;
        std::lock_guard<bthread::Mutex> guard(mutex);
        if (hold_active_ && hold_stats_.hybrid_collect_epoch_id() == hybrid::Local().Active() && last_epoch != hold_epoch_) {
            last_epoch = hold_epoch_;
            hold_stats_.set_txn_count(hold_stats_.txn_count() + 1);
        }
    }

    // Caller holds mutex, including during Pending/unlock and eviction handshakes.
    const page_table_service::PageHoldStats& HoldStatsNoLock() const {
        return hold_stats_;
    }

    struct CostSnapshot { bool usable; bool upgrade; };
    // Advisory only: never grants a permission or changes buffer/page state.
    CostSnapshot SnapshotForCost(bool write) {
        std::lock_guard<bthread::Mutex> guard(mutex);
        const bool permission = write ? remote_mode == LockMode::EXCLUSIVE
                                     : remote_mode != LockMode::NONE;
        const bool busy = head_ || handoffs_ || is_pending || is_granting || is_evicting ||
                          (write ? lock != 0 : lock == EXCLUSIVE_LOCKED);
        return {permission && !busy, write && remote_mode == LockMode::SHARED};
    }

    // The callback must perform local memory/log-buffer work only. Holding the
    // mutex prevents Pending from turning this optional cleanup into a push.
    template <typename Fn>
    bool TryWithExclusiveLocal(Fn&& fn) {
        std::unique_lock<bthread::Mutex> guard(mutex, std::try_to_lock);
        if (!guard.owns_lock() || remote_mode != LockMode::EXCLUSIVE || lock != 0 ||
            head_ || handoffs_ || is_pending || is_granting || is_evicting) return false;
        return fn();
    }

    LRLocalPageLock(page_id_t pid, page_cost::PageCostStats* stats = nullptr, int table = -1)
        : cost_stats_(stats), stats_table_id_(table) {
        page_id = pid;
        lock = 0;
        remote_mode = LockMode::NONE;
        is_evicting = false;
        is_released = true;

        dest_node_id = INVALID_NODE_ID;
    }

    void setDestNodeID(node_id_t node_id){
        std::lock_guard<bthread::Mutex> lk(mutex);
        dest_node_id = node_id;
    }
    void setDestNodeIDNoBlock(node_id_t node_id_){
        dest_node_id = node_id_;
    }
    int getDestNodeID(){
        std::lock_guard<bthread::Mutex> lk(mutex);
        return dest_node_id;
    }
    int getDestNodeIDNoBlock() const {
        return dest_node_id;
    }
    void addToPushListNoBlock(node_id_t dest_node_id){
        push_list.emplace_back(dest_node_id);
    }
    std::list<node_id_t> getPushList() {
        std::lock_guard<bthread::Mutex> lk(mutex);
        std::list<node_id_t> ret = push_list;
        push_list.clear();
        return ret;
    }
    
    // 页锁竞争时的让出：同节点纯自旋会把 CPU 打满，而且页 X 可能正被一个
    // 正在做同步 RPC（过户确认/推页）的 fiber 持有着，自旋只会白烧。
    // 项目 fiber 和 bthread 各自在其调度器上挂起，普通线程短暂休眠。
    static inline void BackoffWhileWaiting() {
        Scheduler* sched = Scheduler::GetThis();
        if (sched != nullptr) {
            Fiber* cur = Fiber::GetThis().get();
            if (cur != Scheduler::GetMainFiber()) {
                sched->YieldWithTimeOnThread(10, (int)getThreadID());
                return;
            }
        }
        if (bthread_self()) bthread_usleep(10);
        else ::usleep(10);
    }

    bool LockShared() { return Acquire(false); }
    bool LockExclusive() { return Acquire(true); }

    // 这个函数是在 PushPage 中调用的，也就是数据真正到达了本地，写入缓存区后，才调用这个函数，把 update_success 设置为 true
    void RemotePushPageSuccess(node_id_t source_node, uint64_t log_wait_ns){
        std::unique_lock<bthread::Mutex> l(mutex);
        assert(is_granting == true);
        update_success = true;
        push_stats_ = {source_node, log_wait_ns};
        Signal(data_event_);
    }

    void RemoteNotifyLockSuccess(bool xlock, bool is_newest, uint64_t epoch){
        mutex.lock();
        assert(is_granting == true);
        hold_epoch_ = epoch;
        if(xlock) assert(lock == EXCLUSIVE_LOCKED);
        else assert(lock > 0); 
        success_return = true;

        need_wait = !is_newest;
    
        Signal(grant_event_);
    }

    double TryGetPushData(table_id_t table_id, PushStats* stats){
        struct timespec start_time, end_time;
        clock_gettime(CLOCK_REALTIME, &start_time);
        
        std::unique_lock<bthread::Mutex> lock(mutex);
        assert(is_granting == true);

        Await(lock, update_success, data_event_);
        clock_gettime(CLOCK_REALTIME, &end_time);
        update_success = false;
        *stats = push_stats_;
        push_stats_ = {};
        return (end_time.tv_sec - start_time.tv_sec) + (double)(end_time.tv_nsec - start_time.tv_nsec) / 1000000000.0;
    }

    // 调用时机：fetch s/x page 的时候，无法立刻获得锁，我就来尝试看看能不能拿到锁
    bool TryRemoteLockSuccess(table_id_t table_id, double* wait_push_time, PushStats* stats){
        std::unique_lock<bthread::Mutex> lock(mutex);
        assert(is_granting == true);
        // 等待远程锁成功通知
        Await(lock, success_return, grant_event_);
        // LOG(INFO) << "Wait Lock Success , table_id = " << table_id << " page_id = " << page_id;
        // update_node == -1：不需要获取最新数据页，否则表示需要从最新节点获取，update_node 的值就是最新数据所在的节点
        // push_or_pull = true：远程推送过来，=false：当前节点需要主动去拉取
        bool ret = need_wait;
        if(!need_wait){
            assert(update_success == false); 
        } else{
            // 需要等待远程把数据给推送过来
            struct timespec start_time, end_time;
            clock_gettime(CLOCK_REALTIME, &start_time);
            Await(lock, update_success, data_event_);

            clock_gettime(CLOCK_REALTIME, &end_time);
            auto wait = (end_time.tv_sec - start_time.tv_sec) + (double)(end_time.tv_nsec - start_time.tv_nsec) / 1000000000;
            if(wait_push_time != nullptr){
                *wait_push_time = wait;
            }
            update_success = false;
            *stats = push_stats_;
            push_stats_ = {};
            need_wait = false;
        }
        // LOG(INFO) << "Wait Page Push Success , table_id = " << table_id << " page_id = " << page_id;
        // 重置远程加锁成功标志位
        success_return = false;
        return ret;
    }

    bool TryBeginEvict(){
        // is_evicting：我正在选这孩子淘汰，你们这些线程别来沾边
        std::unique_lock<bthread::Mutex> lk(mutex, std::try_to_lock);
        if (!lk.owns_lock()) return false;
        if (head_ || handoffs_ || is_evicting || is_released){
            return false;
        }
        // lock = 0 -> 说明不持有远程锁或者持有远程锁但是对页面操作完释放了本地的 latch
        // is_granting ==1 -> 一定是 lock > 0, 正在申请远程锁
        // is_pending == 1 -> 你还在用， 让你放的时候没放掉， 等你用完自己放
        // TODO：这里参数的选择可能有问题，后面优化下
        if (lock == 0 && !is_granting && !is_pending){
            is_evicting = true;
            return true;
        }
        return false;
    }

    void EndEvict(){
        std::lock_guard<bthread::Mutex> lk(mutex);
        assert(is_evicting);
        is_evicting = false;
        Advance();
    }

    bool isEvicting() {
        std::lock_guard<bthread::Mutex> lk(mutex);
        return is_evicting;
    }

    // 调用LockExclusive()或者LockShared()之后, 如果返回true, 则需要调用这个函数将granting状态转换为shared或者exclusive
    void LockRemoteOK(node_id_t node_id, uint64_t epoch = 0){
        mutex.lock();
        assert(is_granting == true);
        // Immediate grant supplies the response epoch; queued grant already
        // received it in RemoteNotifyLockSuccess.
        if (epoch) hold_epoch_ = epoch;
        // 可以通过lock的值来判断远程的锁模式，因为LockMode::GRANTING和LockMode::UPGRADING的时候其他线程不能加锁
        if(lock == EXCLUSIVE_LOCKED){
            remote_mode = LockMode::EXCLUSIVE;
        }
        else{
            remote_mode = LockMode::SHARED;
        }
        // assert(is_released);
        is_granting = false;
        is_released = false;
        Advance();
        mutex.unlock();
    }

    std::pair<int,bool> tryUnlockShared(){
        int unlock_remote = 0;
        bool need_unpin = false;
        mutex.lock();
        // SQL 验证
        assert(lock > 0);
        assert(lock != EXCLUSIVE_LOCKED);
        assert(!is_granting);
        // 如果释放了当前锁后，可以释放了
        if ((lock - 1) == 0 && RecallDue()){
            is_released = true;
            unlock_remote = (remote_mode == LockMode::SHARED) ? 1 : 2;
        }else if ((lock - 1) == 0){
            need_unpin = true;
        }
        return std::make_pair(unlock_remote , need_unpin);
    }

    lock_t getLock() const {
        return lock;
    }

    // 返回<是否需要释放远程锁， 是否需要push页面>
    void UnlockShared() {
        --lock;
        if(lock == 0 && RecallDue()){
            before_recall_ = 0;
            is_pending = false; // 释放远程锁后，将is_pending置为false
            EndHoldNoLock();
            remote_mode = LockMode::NONE;
        }
    }

    int tryUnlockExclusive(){
        int unlock_remote = 0;
        mutex.lock();
        assert(remote_mode == LockMode::EXCLUSIVE);
        assert(lock == EXCLUSIVE_LOCKED);
        assert(!is_granting);
        if (RecallDue()){
            is_released = true;
            unlock_remote = 2;
        }
        return unlock_remote;
    }
    void UnlockExclusive(){
        lock = 0;
        if(RecallDue()){
            before_recall_ = 0;
            is_pending = false; // 释放远程锁后，将is_pending置为false
            EndHoldNoLock();
            remote_mode = LockMode::NONE;
        }
    }


    int UnlockAny(){
        // 这个函数在一个线程结束的时候调用，此时本地的锁已经释放，远程的锁也应该释放
        int unlock_remote; // 0表示不需要释放远程锁, 1表示需要释放S锁, 2表示需要释放X锁
        mutex.lock();
        assert(lock == 0);
        assert(!is_granting && !is_pending);
        is_released = true;
        if(remote_mode == LockMode::NONE){
            // 远程没有持有锁
            unlock_remote = 0;
            mutex.unlock();
        }
        else if(remote_mode == LockMode::SHARED){
            unlock_remote = 1;
            EndHoldNoLock();
            remote_mode = LockMode::NONE;
        }
        else if(remote_mode == LockMode::EXCLUSIVE){
            unlock_remote = 2;
            EndHoldNoLock();
            remote_mode = LockMode::NONE;
        }
        else{
            assert(false);
        }
        return unlock_remote;
    }

    // 调用UnlockExclusive()或者UnlockShared()之后, 如果返回true, 则需要调用这个函数释放本地的mutex
    void UnlockRemoteOK(){
        Advance();
        mutex.unlock();
    }

    // Called with the mutex retained by Pending or local release. The owner of
    // this handoff is the only caller that may retire the old frame.
    node_id_t BeginHandoff() {
        ++handoffs_;
        const node_id_t dest = dest_node_id;
        dest_node_id = INVALID_NODE_ID;
        mutex.unlock();
        return dest;
    }
    void FinishHandoff() {
        std::lock_guard<bthread::Mutex> guard(mutex);
        assert(handoffs_ > 0);
        --handoffs_;
        Advance();
    }

    int Pending(node_id_t n, bool xpending){
        int unlock_remote = 0;
        mutex.lock();
        assert(!is_pending);
        before_recall_ = lazy_fifo_recall ? queued_ : 0;

        // 如果远程还持有锁
        if(!is_granting && remote_mode != LockMode::NONE) {
            assert(remote_mode == LockMode::SHARED || remote_mode == LockMode::EXCLUSIVE);
            // An idle page may still have waiters parked behind an eviction
            // or a previous handoff. Its completion will advance this prefix.
            if (lock == 0 && (!before_recall_ || !HasPermission(head_->write))) {
                // 立刻在远程释放锁
                unlock_remote = (remote_mode == LockMode::SHARED) ? 1 : 2;
                is_released = true;
                EndHoldNoLock();
                remote_mode = LockMode::NONE;
                // 在函数外部unlock
            }
            else{   //如果有人在用，那就等待锁释放
                is_pending = true;
            }
        }
        else if(!is_granting && remote_mode == LockMode::NONE){ 
            // 我魔改之后，这种应该不会出现了，因为一定只有一个节点会发送 Pending
            assert(false);
            // unlock_remote = 3; 
        }
        else if(is_granting && remote_mode == LockMode::SHARED){  
            // 远程已经获取了S锁，正在申请X锁
            // 注意此时本地一定不在使用共享锁，因为如果在用的话不会向远程申请，而是等到它用完
            assert(lock == EXCLUSIVE_LOCKED);
            if(xpending){ 
                is_pending = true;
            }
            else{
                // 要求释放S锁
                unlock_remote = 1;
                EndHoldNoLock();
                remote_mode = LockMode::NONE;

                // 在函数外部unlock
            }
        }
        else if(is_granting && remote_mode == LockMode::NONE){
            // 这里考虑两种情况，第一种是没有主动释放锁，0->X / 0->S, 本地还未来得及将remote_mode设置为SHARED或者EXCLUSIVE
            // 第二种是主动释放锁，接受了过时的pending，而又来了新的加锁请求
            // 无论xpengding是true还是false, 都一样
            is_pending = true;
        }
        else{
            // is_granting == true, remote_mode == EXCLUSIVE
            assert(false);
        }
        if (!is_pending) before_recall_ = 0;
        return unlock_remote;
    }

    int getLockType(){
        assert(lock != 0);
        if (lock != EXCLUSIVE_LOCKED){
            return 1;
        }
        return 2;
    }

    void VarifyRemoteLock(bool status){
        mutex.lock();
        if(status == true){
            // x lock remote
            assert(remote_mode == LockMode::EXCLUSIVE);
        } else{
            // s lock remote
            assert(remote_mode == LockMode::SHARED || remote_mode == LockMode::EXCLUSIVE);
        }
        mutex.unlock();
    }

    void lockMtx(){
        mutex.lock();
    }
    void UnlockMtx(){
        Advance();
        mutex.unlock();
    }

    // Debug
    bool IsUpgrading() {
        std::lock_guard<bthread::Mutex> l(mutex);
        return remote_mode == LockMode::SHARED && is_granting;
    }

    // Debug
    bool HasOwner() {
        std::lock_guard<bthread::Mutex> l(mutex);
        return (remote_mode == LockMode::SHARED || remote_mode == LockMode::EXCLUSIVE);
    }

    int getUnlockType(){
        mutex.lock();
        if (remote_mode == LockMode::NONE){
            return 0;
        }else if (remote_mode == LockMode::EXCLUSIVE){
            return 2;
        }else if (remote_mode == LockMode::SHARED){
            return 1;
        }else {
            assert(false);
        }
        return -1;
    }
};

// Lazy Release的锁表
class LRLocalPageLockTable{ 
public:  
    // 默认容量保持 ComputeNodeBufferPageSize 不变（兼容 SQL 模式以及不传参的旧调用）；
    // 负载模式下由 ComputeNode 根据每张表/B+ 树/FSM 的实际页面数量传入对应容量。
    explicit LRLocalPageLockTable(size_t capacity = ComputeNodeBufferPageSize,
                                  page_cost::PageCostStats* stats = nullptr, int table = -1)
        : capacity_(capacity), stats_(stats), table_(table) {
        page_table = new LRLocalPageLock*[capacity_];
        for(size_t i = 0; i < capacity_; i++){
            page_table[i] = new LRLocalPageLock(i, stats, table);
        }
    }

    ~LRLocalPageLockTable(){
        if (page_table != nullptr){
            for(size_t i = 0; i < capacity_; i++){
                delete page_table[i];
            }
            delete[] page_table;
            page_table = nullptr;
        }
    }

    LRLocalPageLock* GetLock(page_id_t page_id) {
        CHECK(page_id >= 0);
        // 预分配范围内不获取 entries_mutex_。
        if (size_t(page_id) < capacity_) return page_table[page_id];
        std::lock_guard<std::mutex> guard(entries_mutex_);
        auto& entry = entries_[page_id];
        if (!entry) entry = std::make_unique<LRLocalPageLock>(page_id, stats_, table_);
        return entry.get();
    }

    // 预分配数组的容量，不是最大合法页号。
    size_t capacity() const { return capacity_; }
    
private:
    size_t capacity_ = 0;
    page_cost::PageCostStats* stats_;
    int table_;
    LRLocalPageLock** page_table = nullptr;
    std::mutex entries_mutex_;
    // 只保存预分配范围以外的页锁。
    std::map<page_id_t, std::unique_ptr<LRLocalPageLock>> entries_;
};
