#pragma once
#include "common.h"
#include "config.h"
#include "GPLM/global_page_lock.h"
#include "GPLM/global_LR_page_lock.h"
#include "GPLM/global_partition_lock.h"

#include <iostream>
#include <list>
#include <algorithm> 
#include <mutex>
#include <map>
#include <memory>
#include <cassert>
#include <brpc/channel.h>

class GlobalLockTable{ 
public:  
    explicit GlobalLockTable(size_t capacity = ComputeNodeBufferPageSize)
        : capacity_(capacity) {
        compute_channels = new brpc::Channel*[MaxComputeNodeCount];
        for(int i=0; i<MaxComputeNodeCount; i++){
            compute_channels[i] = new brpc::Channel();
        }

        basic_page_table = new GlobalPageLock *[capacity_];
        for (size_t i = 0; i < capacity_; i++) {
            GlobalPageLock *lock = new GlobalPageLock(i);
            basic_page_table[i] = lock;
        }
        lr_page_table = new LR_GlobalPageLock *[capacity_];
        for (size_t i = 0; i < capacity_; i++) {
            LR_GlobalPageLock *lock = new LR_GlobalPageLock(i, compute_channels);
            lr_page_table[i] = lock;
        }
        partition_table = new GlobalPartionLock *[MaxPartitionCount];
        for (int i = 0; i < MaxPartitionCount; i++) {
            GlobalPartionLock *lock = new GlobalPartionLock(i);
            partition_table[i] = lock;
        }
    }

    // 最基础的锁
    GlobalPageLock* Basic_GetLock(page_id_t page_id){
        assert((size_t)page_id < capacity_);
        return basic_page_table[page_id];
    }

    LR_GlobalPageLock* LR_GetLock(page_id_t page_id) {
        CHECK(page_id >= 0);
        // 预分配范围内直接查数组；只有越界页号才进入 map。
        if (size_t(page_id) < capacity_) return lr_page_table[page_id];
        std::lock_guard<std::mutex> guard(entries_mutex_);
        auto& entry = entries_[page_id];
        if (!entry) {
            entry = std::make_unique<LR_GlobalPageLock>(page_id, compute_channels);
            entry->Reset();
        }
        return entry.get();
    }

    GlobalPartionLock* GetPartitionLock(partition_id_t partition_id){
        return partition_table[partition_id];
    }
    
    // 建立这张锁表到全部主节点的 RPC
    void BuildRPCConnection(std::vector<std::string> compute_node_ips, std::vector<int> compute_node_ports){
        brpc::ChannelOptions options;
        // options.timeout_ms = 5000; // 5秒超时
        options.timeout_ms = 0x7fffffff; // 2147483647ms
        SET_BRPC_RDMA_OPTION(options, use_rdma);
        options.connect_timeout_ms = 1000; // 1s
        options.max_retry = 10;
        assert(compute_node_ips.size() == (size_t)ComputeNodeCount);
        for(int i=0; i<ComputeNodeCount; i++){
            std::string ip = compute_node_ips[i];
            int port = compute_node_ports[i];
            std::string remote_node = ip + ":" + std::to_string(port);
            if(compute_channels[i]->Init(remote_node.c_str(), &options) != 0) {
                LOG(ERROR) << "Fail to init channel"; 
                exit(1);
            }
            else{
            }
        }
    }

    void Reset(){
        std::lock_guard<std::mutex> guard(entries_mutex_);
        for (auto& entry : entries_) entry.second->Reset();
        if(basic_page_table != nullptr){
            for(size_t i = 0; i < capacity_; i++){
                basic_page_table[i]->Reset();
            }
        }
        if(lr_page_table != nullptr){
            for(size_t i = 0; i < capacity_; i++){
                lr_page_table[i]->Reset();
            }
        }
        if(partition_table != nullptr){
            for(int i=0; i<MaxPartitionCount; i++){
                partition_table[i]->Reset();
            }
        }
    }

    // 预分配数组的容量；LR_GetLock 允许访问此范围以外的页号。
    size_t capacity() const { return capacity_; }

    void DumpHolds(std::ostream& out, table_id_t table) {
        for (size_t page = 1; page < capacity_; ++page)
            lr_page_table[page]->DumpHolds(out, table);
        std::vector<LR_GlobalPageLock*> extra;
        {
            std::lock_guard<std::mutex> guard(entries_mutex_);
            for (const auto& entry : entries_) extra.push_back(entry.second.get());
        }
        for (auto* page : extra) page->DumpHolds(out, table);
    }

private:
    size_t capacity_ = 0;
    std::mutex entries_mutex_;
    // 只保存预分配范围以外的页锁。
    std::map<page_id_t, std::unique_ptr<LR_GlobalPageLock>> entries_;
    GlobalPageLock** basic_page_table = nullptr;
    LR_GlobalPageLock** lr_page_table = nullptr;
    GlobalPartionLock** partition_table = nullptr;

    brpc::Channel** compute_channels;
};
