#include "scheduler.h"

#include "assert.h"
#include "fiber/thread.h"
#include <chrono>
#include <butil/logging.h>
#include <mutex>
#include <unistd.h>

static thread_local Scheduler* t_scheduler = nullptr;
static thread_local Fiber* t_scheduler_fiber = nullptr;
static thread_local bool t_job_finished = false;

void Scheduler::setJobFinish(bool value){
    t_job_finished = value;
}

Scheduler::Scheduler(size_t threads, bool use_caller, const std::string& name)
    :m_name(name) {
    assert(threads > 0);
    if (use_caller){
        // 初始化一下 t_fiber ，作为调度协程
        Fiber::GetThis();
        --threads;
        assert(GetThis() == nullptr);
        t_scheduler = this;
        m_rootFiber.reset(new Fiber(std::bind(&Scheduler::run, this), 0, true));
        Thread::SetName(m_name);

        t_scheduler_fiber = m_rootFiber.get();
        m_rootThread = getThreadID();
        m_threadIds.push_back(m_rootThread);
    }else {
        m_rootThread = -1;
    }
    m_threadCount = threads;
}

Scheduler::Scheduler(const std::string &name){
    m_name = name;
    // 不采用 caller 模式
    m_rootThread = -1;
    m_threadCount = 0;
}

Scheduler::~Scheduler(){
    assert(m_stopping);
    if (GetThis() == this){
        t_scheduler = nullptr;
    }
}

Scheduler* Scheduler::GetThis() {
    return t_scheduler;
}

Fiber* Scheduler::GetMainFiber() {
    return t_scheduler_fiber;
}

int Scheduler::addThread(){
    MutexType::Lock lock(m_mutex);
    assert(m_name == "SQL_Scheduler");
    // LOG(INFO) << "Add A Thread\n";
    m_threads.emplace_back(new Thread(std::bind(&Scheduler::sql_run , this) , m_name + "_" + std::to_string(m_threadCount)));
    m_threadIds.push_back(m_threads[m_threadCount]->getID());

    int ret = m_threads[m_threadCount]->getID();
    m_threadCount++;

    return ret;
}

void Scheduler::start(){
    MutexType::Lock lock(m_mutex);
    if (!m_stopping){
        return;
    }
    std::cout << "Scheduler Start\n";
    m_stopping = false;
    assert(m_threads.empty());
    m_threads.resize(m_threadCount);
    for(size_t i = 0; i < m_threadCount; ++i) {
        if (m_name == "SQL_Scheduler"){
            m_threads[i].reset(new Thread(std::bind(&Scheduler::sql_run, this)
                            , m_name + "_" + std::to_string(i)));
        }else if (m_name == "PushPageScheduler"){
            m_threads[i].reset(new Thread(std::bind(&Scheduler::push_page_run, this)
                            , m_name + "_" + std::to_string(i)));
        }else {
            m_threads[i].reset(new Thread(std::bind(&Scheduler::run, this)
                            , m_name + "_" + std::to_string(i)));
        }
        m_threadIds.push_back(m_threads[i]->getID());
    }
    lock.unlock();
}

void Scheduler::stop(){
    std::cout << "Scheduler Stop\n";
    m_autoStop = true;
    if(m_rootFiber
        && m_threadCount == 0
        && (m_rootFiber->getState() == Fiber::TERM
            || m_rootFiber->getState() == Fiber::INIT)) {
        std::cout << "Scheduler Stopped";
        m_stopping = true;

        if(stopping()) {
            return;
        }
    }

    if (m_rootThread != -1){
        assert(GetThis() == this);
    }else {
        assert(GetThis() != this);
    }

    m_stopping = true;
    for(size_t i = 0; i < m_threadCount; ++i) {
        tickle();
    }

    if(m_rootFiber) {
        tickle();
    }

    if (m_rootFiber){
        if(!stopping()) {
            m_rootFiber->call();
        }
    }

    std::vector<Thread::ptr> thrs;
    {
        MutexType::Lock lock(m_mutex);
        thrs.swap(m_threads);
    }

    for (auto &i : thrs){
        i->join();
    }   
}

void Scheduler::setThis() {
    t_scheduler = this;
}

void Scheduler::WakeWorkerNoLock(int thread) {
    auto it = thread == -1 ? sleepers_.begin() : sleepers_.find(thread);
    if (it != sleepers_.end()) {
        it->second->notify_one();
        sleepers_.erase(it);
    }
}

void Scheduler::tickle() {
    MutexType::Lock lock(m_mutex);
    while (!sleepers_.empty()) WakeWorkerNoLock(-1);
}

bool Scheduler::stopping() {
    MutexType::Lock lock(m_mutex);
    return m_autoStop && m_stopping
        && m_fibers.empty() && m_activeThreadCount == 0;
}

void Scheduler::idle() {
    // std::cout << "idle" << "\n";
    while(!stopping()) {
        Fiber::YieldToHold();
    }
}


void Scheduler::switchTo(int thread) {
    assert(Scheduler::GetThis() != nullptr);
    if(Scheduler::GetThis() == this) {
        if(thread == -1 || thread == getThreadID()) {
            return;
        }
    }
    schedule(Fiber::GetThis(), thread);
    Fiber::YieldToHold();
}

void Scheduler::scheduleToSlice(Fiber::ptr fiber, size_t slice_id, int thread) {
    assert(fiber);
    schedule(fiber, thread);
}

void Scheduler::scheduleToSlice(std::function<void()> cb, size_t slice_id, int thread) {
    if(!cb) {
        return;
    }
    schedule(cb, thread);
}

void Scheduler::markPushReady(LLSN now_persist_lsn){
    LLSN observed = m_push_ready_lsn.load(std::memory_order_relaxed);
    while (observed < now_persist_lsn &&
           !m_push_ready_lsn.compare_exchange_weak(observed, now_persist_lsn,
                                                   std::memory_order_release,
                                                   std::memory_order_relaxed)) {
    }
}

void Scheduler::push_page_run(){
    setThis();
    if (getThreadID() != m_rootThread){
        t_scheduler_fiber = Fiber::GetThis().get();
    }
    Fiber::ptr cb_fiber;
    FiberAndThread ft;

    while (true){
        ft.reset();
        bool is_active = false;
        {
            MutexType::Lock lock(m_mutex);
            LLSN ready_lsn = m_push_ready_lsn.load(std::memory_order_acquire);
            auto it = m_fibers.begin();
            while (it != m_fibers.end()){
                // 如果这个任务不是指定我执行的，那我就跳过
                if(it->thread != -1 && it->thread != getThreadID()) {
                    ++it;
                    continue;
                }
                assert(it->fiber || it->thread);
                
                // 如果这个协程已经有别的线程在跑了
                if (it->fiber && it->fiber->getState() == Fiber::State::EXEC){
                    ++it;
                    continue;
                }

                if (!it->can_push_page && (it->wait_lsn == 0 || it->wait_lsn <= ready_lsn)){
                    it->can_push_page = true;
                }

                if (!it->can_push_page){
                    ++it;
                    // 还没准备好推送页面呢，等着吧
                    continue;
                }

                ft = *it;
                m_fibers.erase(it++);
                m_queueSize.fetch_sub(1, std::memory_order_relaxed);
                if (ft.fiber) ft.fiber->ClearQueued();   // 出队 = 释放"已排队"权
                ++m_activeThreadCount;
                is_active = true;
                break;
            }
        }

        if (ft.fiber && (ft.fiber->getState() != Fiber::State::TERM
                    && ft.fiber->getState() != Fiber::State::EXCEPT)){
            ft.fiber->swapIn();

            --m_activeThreadCount;
            if (ft.fiber->getState() == Fiber::State::READY){
                schedule(ft.fiber, getThreadID());
            } else if(ft.fiber->getState() != Fiber::TERM
                && ft.fiber->getState() != Fiber::EXCEPT) {
                ft.fiber->m_state = Fiber::HOLD;
            }
            ft.reset();
        }else if (ft.cb){
            if(cb_fiber) {
                cb_fiber->reset(ft.cb);
            } else {
                cb_fiber.reset(new Fiber(ft.cb));
            }
            ft.reset();
            cb_fiber->swapIn();
            --m_activeThreadCount;
            if(cb_fiber->getState() == Fiber::READY) {
                schedule(cb_fiber, getThreadID());
                cb_fiber.reset();
            } else if(cb_fiber->getState() == Fiber::EXCEPT
                    || cb_fiber->getState() == Fiber::TERM) {
                cb_fiber->reset(nullptr);
            } else {//if(cb_fiber->getState() != Fiber::TERM) {
                cb_fiber->m_state = Fiber::HOLD;
                cb_fiber.reset();
            }
        }else {
            if(is_active) {
                --m_activeThreadCount;
                continue;
            }
            usleep(10);
        }
    }
}

bool Scheduler::TakeReady(FiberAndThread& task, int thread) {
    using Clock = std::chrono::high_resolution_clock;
    using Micros = std::chrono::microseconds;
    std::unique_lock<MutexType> guard(m_mutex);
    for (;;) {
        auto deadline = Clock::time_point::max();
        for (auto it = m_fibers.begin(); it != m_fibers.end(); ++it) {
            if (it->thread != -1 && it->thread != thread) continue;
            // switchTo() may enqueue a migrating fiber shortly before swapOut.
            if (it->fiber && it->fiber->getState() == Fiber::EXEC) {
                deadline = std::min(deadline, Clock::now() + Micros(10));
                continue;
            }
            const auto us = it->fiber ? it->fiber->readyAtUs() : it->delay_us;
            if (us) {
                const Clock::time_point ready{Micros(us)};
                if (Clock::now() < ready) {
                    deadline = std::min(deadline, ready);
                    continue;
                }
            }
            task = std::move(*it);
            m_fibers.erase(it);
            m_queueSize.fetch_sub(1, std::memory_order_relaxed);
            if (task.fiber) {
                task.fiber->setReadyAtUs(0);
                task.fiber->ClearQueued();
            }
            ++m_activeThreadCount;
            return true;
        }
        if (m_autoStop && m_stopping && m_fibers.empty() && !m_activeThreadCount && !m_parkedEvents) return false;
        // Publication of an idle worker and the wait are atomic with enqueue.
        static thread_local std::condition_variable_any wake;
        sleepers_[thread] = &wake;
        if (deadline == Clock::time_point::max()) wake.wait(guard);
        else wake.wait_until(guard, deadline);
        sleepers_.erase(thread);
    }
}

void Scheduler::sql_run() { run(); }

void Scheduler::run() {
    setThis();
    const int thread = getThreadID();
    if (thread != m_rootThread) t_scheduler_fiber = Fiber::GetThis().get();
    Fiber::ptr cb_fiber;
    FiberAndThread ft;
    while (!t_job_finished && TakeReady(ft, thread)) {
        if (ft.fiber && (ft.fiber->getState() != Fiber::State::TERM
                    && ft.fiber->getState() != Fiber::State::EXCEPT)){
            ft.fiber->swapIn();

            --m_activeThreadCount;
            if (ft.fiber->getState() == Fiber::State::READY){
                schedule(ft.fiber, getThreadID());
            } else if(ft.fiber->getState() != Fiber::TERM
                && ft.fiber->getState() != Fiber::EXCEPT) {
                ft.fiber->m_state = Fiber::HOLD;
            }
            ft.reset();
        }else if (ft.cb){
            if(cb_fiber) {
                cb_fiber->reset(ft.cb);
            } else {
                cb_fiber.reset(new Fiber(ft.cb));
            }
            ft.reset();
            cb_fiber->swapIn();
            --m_activeThreadCount;
            if(cb_fiber->getState() == Fiber::READY) {
                schedule(cb_fiber, getThreadID());
                cb_fiber.reset();
            } else if(cb_fiber->getState() == Fiber::EXCEPT
                    || cb_fiber->getState() == Fiber::TERM) {
                cb_fiber->reset(nullptr);
            } else {//if(cb_fiber->getState() != Fiber::TERM) {
                cb_fiber->m_state = Fiber::HOLD;
                cb_fiber.reset();
            }
        } else {
            --m_activeThreadCount;
        }
        ft.reset();
        if (m_autoStop && !m_activeThreadCount) tickle();
    }
}
