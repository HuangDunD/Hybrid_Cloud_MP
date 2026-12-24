cmake_minimum_required(VERSION 3.10)

project(Chimera)

option(LINK_SO "Whether are linked dynamically" ON)
option(HYBRID_EXECUTION_DIAGNOSTICS "Collect per-transaction Hybrid execution and permission timings" OFF)
option(HYBRID_PHASE_DIAGNOSTICS "Collect per-phase Hybrid WAL and commit diagnostics" OFF)
if(HYBRID_EXECUTION_DIAGNOSTICS)
    add_definitions(-DHYBRID_EXECUTION_DIAGNOSTICS)
endif()
if(HYBRID_PHASE_DIAGNOSTICS)
    add_definitions(-DHYBRID_PHASE_DIAGNOSTICS)
endif()
add_compile_options(-w -Wno-deprecated-declarations)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

execute_process(
    COMMAND bash -c "find ${PROJECT_SOURCE_DIR}/ -type d -regex \".*output/include$\" | head -n1 | xargs -r dirname | tr -d '\n'"
    OUTPUT_VARIABLE OUTPUT_PATH
)

set(CMAKE_PREFIX_PATH ${OUTPUT_PATH})

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -w -Wno-unused-result -fPIC")

set(CMAKE_CXX_STANDARD 17)

# set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address")
add_library(openssl_compat STATIC common/compat/openssl_compat.cc)
target_include_directories(openssl_compat SYSTEM PRIVATE ${OPENSSL_INCLUDE_DIR})

# set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address")

include(FindThreads)
include(FindProtobuf)

# set protobuf path
set(PROTO_DIR "${PROJECT_SOURCE_DIR}/core")
# find all proto files
file(GLOB_RECURSE PROTO_FILES "${PROTO_DIR}/**/*.proto")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${PROTO_FILES})
# compile proto files
foreach(PROTO_FILE ${PROTO_FILES})
    message("-- Find proto file: ${PROTO_FILE}")
    get_filename_component(PROTO_PATH "${PROTO_FILE}" PATH)
    get_filename_component(PROTO_NAME "${PROTO_FILE}" NAME_WE)
    set(PROTO_OUTPUT "${PROTO_PATH}/${PROTO_NAME}.pb.cc")
    # message("protoc --cpp_out=${PROTO_PATH} --proto_path=${PROTO_PATH} ${PROTO_FILE}")
    execute_process(
        COMMAND ${Protobuf_PROTOC_EXECUTABLE} "--cpp_out=${PROTO_PATH}" "--proto_path=${PROTO_PATH}" "${PROTO_FILE}"
    )
endforeach()

# Search for libthrift* by best effort. If it is not found and brpc is
find_library(THRIFT_LIB NAMES thrift)
if (NOT THRIFT_LIB)
    set(THRIFT_LIB "")
endif()

# snappy / unwind 属于 brpc 的传递依赖，不同机器上安装情况不一致：
# 只装运行时包（libsnappy1v5 / libunwind8）时只有 libsnappy.so.1 / libunwind.so.8，
# 没有链接器需要的无版本号 libsnappy.so / libunwind.so（由 -dev 包提供）。
# 这里按需探测，找到才链，找不到就跳过，避免把库名写死导致换环境链接失败。
find_library(SNAPPY_LIB NAMES snappy)
if (NOT SNAPPY_LIB)
    message(STATUS "libsnappy not found (install libsnappy-dev to link it), skip -lsnappy")
    set(SNAPPY_LIB "")
endif()

find_library(UNWIND_LIB NAMES unwind)
if (NOT UNWIND_LIB)
    message(STATUS "libunwind not found (install libunwind-dev to link it), skip -lunwind")
    set(UNWIND_LIB "")
endif()

# 指定 brpc 根目录（默认使用已安装到 /usr/local 的 brpc；也可用 -DBRPC_ROOT=... 覆盖）
set(BRPC_ROOT "/usr/local" CACHE PATH "Path to brpc root directory")
# 头文件候选路径：直接 include、output/include、源码 src
set(BRPC_INCLUDE_CANDIDATES
    "${BRPC_ROOT}"
    "${BRPC_ROOT}/output/include"
    "${BRPC_ROOT}/src"
)
# 库文件候选路径：output/lib、当前根下的 lib、根的上一级 lib 以及常见的 /home/wlj/lib
set(BRPC_LIB_CANDIDATES
    "${BRPC_ROOT}/output/lib"
    "${BRPC_ROOT}/lib"
    "${BRPC_ROOT}/../lib"
    "/home/wlj/lib"
)

find_path(BRPC_INCLUDE_PATH NAMES brpc/server.h PATHS ${BRPC_INCLUDE_CANDIDATES})
message(STATUS "BRPC_INCLUDE_PATH: ${BRPC_INCLUDE_PATH}")

if(LINK_SO)
    find_library(BRPC_LIB NAMES brpc PATHS ${BRPC_LIB_CANDIDATES})
else()
    find_library(BRPC_LIB NAMES libbrpc.a brpc PATHS ${BRPC_LIB_CANDIDATES})
endif()
if((NOT BRPC_INCLUDE_PATH) OR (NOT BRPC_LIB))
    message(FATAL_ERROR "Fail to find brpc")
endif()
include_directories(${BRPC_INCLUDE_PATH})

find_path(GFLAGS_INCLUDE_PATH gflags/gflags.h)
find_library(GFLAGS_LIBRARY NAMES gflags libgflags)
if((NOT GFLAGS_INCLUDE_PATH) OR (NOT GFLAGS_LIBRARY))
    message(FATAL_ERROR "Fail to find gflags")
endif()
include_directories(${GFLAGS_INCLUDE_PATH})

execute_process(
    COMMAND bash -c "grep \"namespace [_A-Za-z0-9]\\+ {\" ${GFLAGS_INCLUDE_PATH}/gflags/gflags_declare.h | head -1 | awk '{print $2}' | tr -d '\n'"
    OUTPUT_VARIABLE GFLAGS_NS
)
if(${GFLAGS_NS} STREQUAL "GFLAGS_NAMESPACE")
    execute_process(
        COMMAND bash -c "grep \"#define GFLAGS_NAMESPACE [_A-Za-z0-9]\\+\" ${GFLAGS_INCLUDE_PATH}/gflags/gflags_declare.h | head -1 | awk '{print $3}' | tr -d '\n'"
        OUTPUT_VARIABLE GFLAGS_NS
    )
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    include(CheckFunctionExists)
    CHECK_FUNCTION_EXISTS(clock_gettime HAVE_CLOCK_GETTIME)
    if(NOT HAVE_CLOCK_GETTIME)
        set(DEFINE_CLOCK_GETTIME "-DNO_CLOCK_GETTIME_IN_MAC")
    endif()
endif()

set(CMAKE_CPP_FLAGS "${DEFINE_CLOCK_GETTIME} -DGFLAGS_NS=${GFLAGS_NS}")
set(COMPILE_OPT_LEVEL "O0" CACHE STRING "C++ optimization level (O0, O1, O2)")
if(NOT COMPILE_OPT_LEVEL MATCHES "^O[012]$")
    message(FATAL_ERROR "COMPILE_OPT_LEVEL must be O0, O1 or O2")
endif()
set(CMAKE_CXX_FLAGS "${CMAKE_CPP_FLAGS} -DDEBUG -${COMPILE_OPT_LEVEL} -D__const__=__unused__ -pipe -fPIC -fno-omit-frame-pointer -w -std=gnu++17")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -w")
set(CMAKE_BUILD_TYPE Debug)

# 抑制所有编译警告（GCC 和 Clang 通用）
add_compile_options(-w)

find_path(LEVELDB_INCLUDE_PATH NAMES leveldb/db.h)
find_library(LEVELDB_LIB NAMES leveldb)
if ((NOT LEVELDB_INCLUDE_PATH) OR (NOT LEVELDB_LIB))
    message(FATAL_ERROR "Fail to find leveldb")
endif()
include_directories(${LEVELDB_INCLUDE_PATH})

find_package(OpenSSL)
include_directories(${OPENSSL_INCLUDE_DIR})

set(DYNAMIC_LIB
    ${CMAKE_THREAD_LIBS_INIT}
    ${GFLAGS_LIBRARY}
    ${PROTOBUF_LIBRARIES}
    ${LEVELDB_LIB}
    ${OPENSSL_CRYPTO_LIBRARY}
    ${OPENSSL_SSL_LIBRARY}
    ${THRIFT_LIB}
    z
    ${SNAPPY_LIB}
    ${UNWIND_LIB}
    openssl_compat
    dl
    )

# set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O0 -DDEBUG -g")

include_directories(./
                    common
                    core
                    thirdparty
                    workload
                    ${Protobuf_INCLUDE_DIRS}
)

add_library(global STATIC common/config.cc common/rpc_transport.cc)

# Optional real RPC baseline; excluded from normal project builds.
add_executable(brpc_page_bench EXCLUDE_FROM_ALL
    tools/benchmark/brpc_page_bench.cc
    core/compute_node/compute_node.pb.cc)
target_link_libraries(brpc_page_bench global ${BRPC_LIB} ${DYNAMIC_LIB})

add_subdirectory(core)

add_subdirectory(workload)

add_subdirectory(remote_server)

add_subdirectory(compute_server)

add_subdirectory(storage_server)

add_subdirectory(core/sql_executor)

add_subdirectory(wookongdb-mp-client)
add_subdirectory(interactive-client)

add_subdirectory(tests)

