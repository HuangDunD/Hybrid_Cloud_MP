include_directories(base)
include_directories(remote_bufferpool)
include_directories(remote_page_table)
include_directories(compute_node)
include_directories(storage)
include_directories(record)
include_directories(util)
include_directories(connection)
include_directories(dtx)
include_directories(concurrency)

set(BufferPool_SRC 
        )

set(PageTable_SRC 
        remote_page_table/durable_tso.cc
        remote_page_table/remote_page_table.pb.cc
        remote_page_table/remote_partition_table.pb.cc
        remote_page_table/timestamp.pb.cc)

add_library(twopc_protocol STATIC compute_node/twoPC.pb.cc)
target_link_libraries(twopc_protocol PUBLIC ${PROTOBUF_LIBRARIES})

set(ComputeNode_SRC 
        compute_node/prepare_notification.cc
        compute_node/compute_node.pb.cc
        compute_node/calvin.pb.cc)

set(CONNECTION_SRC
        connection/meta_manager.cc)

set(DTX_SRC
        dtx/dtx.cc
        dtx/dtx_exe.cc
        dtx/dtx_mvcc.cc
        dtx/dtx_twopc_mvcc.cc
        dtx/dtx_log.cc)
set(INDEX_SRC
        index/index_manager.cc
        index/bp_tree/blink/blink.cc
)

set(FIBER_SRC
        fiber/fiber.cc
        fiber/scheduler.cc
        fiber/thread.cc
)
set(FSM_SRC
        storage/fsm_tree/s_fsm_tree.cc
        fsm/fsm_tree.cc)



set(GPLM_SRC
        GPLM/global_LR_page_lock.cc
)

add_library(core STATIC
        ${BufferPool_SRC}
        ${PageTable_SRC}
        ${ComputeNode_SRC}
        ${CONNECTION_SRC}
        ${DTX_SRC}
        ${INDEX_SRC}
        ${FIBER_SRC}
        ${FSM_SRC}
        ${GPLM_SRC}
)

add_library(hybrid_collection STATIC hybrid/collection.pb.cc hybrid/collection.cc hybrid/collection_rpc.cc
        hybrid/workload_index.cc hybrid/cost_evaluator.cc hybrid/optimizer.cc hybrid/optimization.cc)
target_link_libraries(hybrid_collection PUBLIC ${PROTOBUF_LIBRARIES} ${BRPC_LIB})
target_link_libraries(core hybrid_collection)

target_link_libraries(core twopc_protocol)

# Boost.System 自 1.69 起为 header-only，新版发行版不再提供 libboost_system，
# 因此仅在本机确实存在该库时才链接，避免 -lboost_system 找不到库而链接失败。
find_library(BOOST_SYSTEM_LIB NAMES boost_system)
if(BOOST_SYSTEM_LIB)
    target_link_libraries(core boost_coroutine boost_context boost_system ${BRPC_LIB})
else()
    target_link_libraries(core boost_coroutine boost_context ${BRPC_LIB})
endif()

set(Storage_SRC
        storage/disk_manager.cc
        storage/log_manager.cc
        storage/wal_segments.cc
        storage/prepare_notifier.cc
        storage/sql_recovery.cc
        storage/logreplay.cc
        undo/store.cc
        storage/page_flusher.cc
        storage/storage_rpc.cc
        storage/sm_manager.cc
        storage/storage_service.pb.cc
        storage/blink_tree/blink_tree.cc    
        storage/fsm_tree/s_fsm_tree.cc
)

add_library(storage STATIC
        ${Storage_SRC})
target_link_libraries(storage twopc_protocol)

set(Record_SRC
        record/rm_file_handle.cc
        record/rm_manager.cc
        record/rm_scan.cc)

set(StorageBuffer_SRC
        storage/buffer/storage_bufferpool.cc
        storage/buffer/replacer/lru_replacer.cc
        )

add_library(load_table STATIC
        ${Record_SRC}
        ${StorageBuffer_SRC}
        ${DTX_SRC})
target_link_libraries(load_table PUBLIC hybrid_collection)

# P1 foundation: deliberately independent of DTX/DataItem until real undo exists.
add_library(mvcc_protocol STATIC mvcc/protocol.cc)
target_link_libraries(mvcc_protocol PUBLIC ${BRPC_LIB} ${DYNAMIC_LIB})
add_library(mvcc_publication STATIC mvcc/publication.pb.cc mvcc/publication_rpc.cc)
target_link_libraries(mvcc_publication PUBLIC mvcc_protocol ${PROTOBUF_LIBRARIES})

# P2: typed undo pages share the existing buffer implementation and writer WAL.
add_library(undo_format STATIC undo/format.cc undo/redo.cc)
target_link_libraries(undo_format PUBLIC ${BRPC_LIB} ${DYNAMIC_LIB})
add_library(undo_compute STATIC undo/manager.cc)
target_link_libraries(undo_compute PUBLIC undo_format ${PROTOBUF_LIBRARIES})
target_link_libraries(core undo_compute)
target_link_libraries(load_table PUBLIC undo_compute)
target_link_libraries(storage undo_format)

add_library(lazy_mvcc STATIC mvcc/row.cc mvcc/lazy_runtime.cc)
target_link_libraries(lazy_mvcc PUBLIC mvcc_protocol undo_compute)
target_link_libraries(storage lazy_mvcc)
target_link_libraries(core lazy_mvcc mvcc_publication)
target_link_libraries(load_table PUBLIC lazy_mvcc mvcc_publication)
