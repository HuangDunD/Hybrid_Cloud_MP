#pragma once

#include <atomic>
#include <condition_variable>
#include <chrono>
#include <deque>
#include <iostream>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <vector>

#include "common.h"
#include "thread.h"
#include "fiber.h"

class Scheduler{
friend class Fiber;
public:
    typedef std::shared_ptr<Scheduler> ptr;
    typedef Mutex MutexType;

    // threads：线程数量
    // use_caller ：是否使用专门的线程调度协程
    Scheduler(size_t threads = 1 , bool use_caller = true , const std::string &name = "");

    // 不指定线程数量，等后续添加线程
    Scheduler(const std::string &name = "");

    ~Scheduler();

    static Scheduler* GetThis();
    static Fiber* GetMainFiber();
    void start();
    int addThread();
    void stop();

    template<class FiberOrCb>
    void schedule(FiberOrCb fc , int thread = -1 , bool can_push_page = true , LLSN wait_lsn = 0){
        MutexType::Lock lock(m_mutex);
        scheduleNoLock(fc, thread, can_push_page, wait_lsn);
    }

    template<class InputIterator>
    void schedule(InputIterator begin, InputIterator end) {
        MutexType::Lock lock(m_mutex);
        while (begin != end) {
            scheduleNoLock(&*begin++, -1, true, 0);
        }
    }

    int getActiveThreadCount(){
        return m_activeThreadCount;
    }

    void YieldWithTime(uint64_t sleep_us){
        YieldWithTimeOnThread(sleep_us, -1);
    }

    size_t getFibersSize() {
        MutexType::Lock lk(m_mutex);
        return m_fibers.size();
    }

    // 只有队列里有空任务的时候，才让出 CPU 给新任务
    void YieldToReadyIfBusy() {
        if (m_queueSize.load(std::memory_order_relaxed) == 0) return;
        Fiber::YieldToReady();
    }

    // 定时挂起本协程，处理任务
    void YieldWithTimeOnThread(uint64_t sleep_us, int thread_id) {
        Fiber::ptr cur = Fiber::GetThis();
        uint64_t current_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch()
        ).count();
        {
            MutexType::Lock lock(m_mutex);
            if (cur->TryMarkQueued()) {
                cur->setReadyAtUs(current_time_us + sleep_us);
                m_fibers.emplace_back(cur, thread_id);
                m_queueSize.fetch_add(1, std::memory_order_relaxed);
                WakeWorkerNoLock(thread_id);
            }
        }
        Fiber::YieldToHold();
    }

    // The caller publishes its pinned fiber before releasing the predicate lock.
    // A signal racing with swapOut can only execute on this worker after the yield.
    template<class Guard, class Predicate>
    void ParkUntil(Guard& guard, Predicate ready) {
        m_parkedEvents.fetch_add(1, std::memory_order_relaxed);
        while (!ready()) {
            guard.unlock();
            Fiber::YieldToHold();
            guard.lock();
        }
        m_parkedEvents.fetch_sub(1, std::memory_order_relaxed);
    }

    void switchTo(int thread = -1);
    std::ostream& dump(std::ostream& os);

    void scheduleToSlice(Fiber::ptr fiber, size_t slice_id, int thread = -1);
    void scheduleToSlice(std::function<void()> cb, size_t slice_id, int thread = -1);
    std::vector<int> getThreadIds() { return m_threadIds; }

    void markPushReady(LLSN now_persist_lsn);

    static void setJobFinish(bool value);
public:
    const std::string& getName() const { 
        return m_name;
    }

protected:
    void setThis();
    virtual void idle();
    virtual bool stopping();
    void run();
    void sql_run();
    void push_page_run();
    virtual void tickle();
    bool hasIdleThreads(){
        return m_idleThreadCount > 0;
    }

private:
    // 无锁启动调度器协程
    template<class FiberOrCb>
    void scheduleNoLock(FiberOrCb fc, int thread , bool can_push_page , LLSN wait_lsn) {
        FiberAndThread ft(fc, thread);
        LLSN ready_lsn = m_push_ready_lsn.load(std::memory_order_relaxed);
        ft.can_push_page = can_push_page || wait_lsn == 0 || wait_lsn <= ready_lsn;
        ft.wait_lsn = wait_lsn;
        // 如果队列里已经有这个任务了，那就立刻把这个任务的时间给设置成 0
        if (ft.fiber) {
            ft.fiber->setReadyAtUs(0);
            if (!ft.fiber->TryMarkQueued()) {
                WakeWorkerNoLock(thread);
                return;
            }
        }
        if(ft.fiber || ft.cb) {
            m_fibers.push_back(ft);
            m_queueSize.fetch_add(1, std::memory_order_relaxed);
        }
        WakeWorkerNoLock(thread);
    }

    struct FiberAndThread {
        /// 协程
        Fiber::ptr fiber;
        /// 协程执行函数
        std::function<void()> cb;
        /// 线程id
        int thread;
        /// 延迟时间（毫秒）
        uint64_t delay_us = 0;
        
        // 给推送页面调度器用的，判断是否可以推送页面了
        bool can_push_page = false;
        LLSN wait_lsn = 0;

        FiberAndThread(Fiber::ptr f, int thr)
            :fiber(f), thread(thr) {
            delay_us = 0;
        }

        FiberAndThread(Fiber::ptr f , int thr , uint64_t delay)
            :fiber(f) , thread(thr) , delay_us(delay){
        }

        FiberAndThread(Fiber::ptr* f, int thr)
            :thread(thr) {
            fiber.swap(*f);
            delay_us = 0;
        }

        FiberAndThread(std::function<void()> f, int thr)
            :cb(f), thread(thr) {
            delay_us = 0;
        }

        FiberAndThread(std::function<void()>* f, int thr)
            :thread(thr) {
            cb.swap(*f);
            delay_us = 0;
        }

        FiberAndThread()
            :thread(-1) {
            delay_us = 0;
        }

        void reset() {
            fiber = nullptr;
            cb = nullptr;
            thread = -1;
            delay_us = 0;
        }
    };

private:
    void WakeWorkerNoLock(int thread);
    bool TakeReady(FiberAndThread& task, int thread);
    std::map<int, std::condition_variable_any*> sleepers_;
    std::atomic<unsigned> m_parkedEvents{0};
    MutexType m_mutex;
    std::vector<Thread::ptr> m_threads;
    std::list<FiberAndThread> m_fibers;
    // m_fibers 的任务条数（无锁快速判断"还有没有别人要跑"）
    std::atomic<size_t> m_queueSize{0};
    // std::list<FiberAndThread> m_timeQueues;         // 定时队列，往这里面放定时任务，时间到了再调度
    // user_caller = true 的时候有效，代表的是调度器所在的协程
    Fiber::ptr m_rootFiber;
    std::string m_name;

protected:
    std::vector<int> m_threadIds;
    size_t m_threadCount = 0;
    std::atomic<size_t> m_activeThreadCount = {0};
    std::atomic<size_t> m_idleThreadCount = {0};
    std::atomic<bool> m_stopping{true};
    std::atomic<bool> m_autoStop{false};
    int m_rootThread = 0;

    std::atomic<LLSN> m_push_ready_lsn{0};

    // SQL 用的参数
    // 目前的想法是，thread_num 个线程跑 RunSQL，然后主线程输入 SQL 后，发送给 Scheduler 的一个数据结构，线程能够感知到，然后去这个数据结构里面取任务做
    // 待办的 SQL
    std::vector<std::string> sqls;
};
