#include "oltp/catalog.h"
#include "common/fatal_checks.h"
#include <brpc/channel.h>
#include <brpc/server.h>
#include <fstream>
#include <gflags/gflags.h>
#include <google/protobuf/util/json_util.h>
#include <thread>
#include <algorithm>

#include "common.h"
#include "util/json_config.h"
#include "config.h"
#include "common/rpc_transport.h"
#include "remote_page_table/remote_page_table_rpc.h"
#include "remote_page_table/remote_partition_table_rpc.h"
#include "remote_page_table/timestamp_rpc.h"
#include "hybrid/collection_rpc.h"

class Server {
public:
    Server() {

        // read config file
        auto server_config =  JsonConfig::load_file("../../config/remote_server_config.json");
        auto local_server = server_config.get("local_server_node");
        rpc_port_ = local_server.get("local_rpc_port").get_int64();
        meta_port_ = local_server.get("local_meta_port").get_int64();

        auto compute_config = JsonConfig::load_file("../../config/compute_node_config.json");
        ConfigureRpcTransport(compute_config.get("use_rdma").get_bool(false));
        auto compute_nodes = compute_config.get("remote_compute_nodes");
        auto compute_ips = compute_nodes.get("remote_compute_node_ips");
        auto compute_ports = compute_nodes.get("remote_compute_node_port");
        for (size_t index = 0; index < compute_ips.size(); index++) {
            compute_node_ips_.push_back(compute_ips.get(index).get_str());
            compute_node_ports_.push_back(compute_ports.get(index).get_int64());
        }
        hybrid_collection_ = std::make_unique<hybrid::CollectionCoordinatorImpl>(compute_node_ips_, compute_node_ports_);
        const auto local_compute = compute_config.get("local_compute_node");
        const auto options = compute_config.get("hybrid_pipeline");
        hybrid_enabled_ = local_compute.get("hybrid_enabled").get_bool(false) &&
                          !options.get("load_rules").get_bool(false);
        if (local_compute.get("txn_system").get_int64(-1) == 2) {
            auto seconds = local_compute.get("page_cost_collect_seconds").get_int64(10);
            CHECK_GE(seconds, 0);
            CHECK_LE(seconds, 3600);
            page_cost_seconds_ = seconds;
        }
        const auto prewarm = local_compute.get("benchmark_prewarm_seconds");
        has_prewarm_ = (prewarm.is_int64() ? double(prewarm.get_int64()) : prewarm.get_double(10)) > 0;
        if (hybrid_enabled_) {
            std::remove("hybrid_reply.json");
            hybrid_request_.set_train_only(options.get("train_only").get_bool(false));
            hybrid_request_.set_protocol(local_compute.get("two_pc_variant").get_str("2pc-cornus"));
            hybrid_request_.set_baseline_seconds(options.get("baseline_seconds").get_uint64(5));
            hybrid_request_.set_calibration_seconds(options.get("calibration_seconds").get_uint64(5));
            hybrid_request_.set_feedback_seconds(options.get("feedback_seconds").get_uint64(0));
            hybrid_request_.set_feedback_min_samples(options.get("feedback_min_samples").get_uint64(100));
            hybrid_request_.set_evaluation_seconds(options.get("evaluation_seconds").get_uint64(5));
            hybrid_request_.set_exclude_storage_fetch(options.get("exclude_storage_fetch").get_bool(true));
            hybrid_request_.set_fix_all_page_keys(options.get("fix_all_page_keys").get_bool(true));
            hybrid_request_.set_validate_fusion(options.get("validate_fusion").get_bool(false));
            const auto fraction = options.get("random_fraction");
            hybrid_request_.set_random_fraction(fraction.is_int64() ? double(fraction.get_int64()) : fraction.get_double(0.5));
            hybrid_request_.set_calibration_hot_pages(options.get("calibration_hot_pages").get_bool(false));
            hybrid_request_.set_calibration_grouped_pages(options.get("calibration_grouped_pages").get_bool(false));
            hybrid_request_.set_calibration_group_percent(options.get("calibration_group_percent").get_uint64(0));
            hybrid_request_.set_calibration_home(options.get("calibration_home").get_bool(false));
            hybrid_request_.set_min_home_samples(options.get("min_home_samples").get_uint64(100));
            hybrid_request_.set_seed(options.get("seed").get_uint64(1));
            hybrid_request_.set_candidate_pages(options.get("candidate_pages").get_uint64(1000));
            hybrid_request_.set_search_pages(options.get("search_pages").get_uint64(0));
            hybrid_request_.set_group_size(options.get("group_size").get_uint64(8));
            hybrid_request_.set_beam_width(options.get("beam_width").get_uint64(8));
            const auto min_page_gain = options.get("min_page_gain_us");
            hybrid_request_.set_min_page_gain_us(min_page_gain.is_int64() ? double(min_page_gain.get_int64())
                                                                         : min_page_gain.get_double(0));
        }

        // Start rpc server
        std::thread t([this]{ 
            // Init rpc server
            // 锁表已下放到各个计算节点，remote_server 不再持有 GlobalLockTable / GlobalValidTable。
            // 这两个 service 现在只为了响应 SendFinish 等少量 RPC 保留，所需的表传 nullptr。
            brpc::Server server;
            CHECK_EQ(server.AddService(hybrid_collection_.get(), brpc::SERVER_DOESNT_OWN_SERVICE), 0);
            page_table_service::PageTableServiceImpl page_table_service_impl(nullptr, nullptr);
            impl_ = &page_table_service_impl;
            if (server.AddService(&page_table_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
                LOG(ERROR) << "Fail to add page_table_service";
                return;
            }
            partition_table_service::PartitionTableImpl partition_table_service_impl(nullptr, nullptr);
            if (server.AddService(&partition_table_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
                LOG(ERROR) << "Fail to add partition_table_service";
                return;
            }
            timestamp_service::TimeStampServiceImpl timestamp_service_impl;
            if (server.AddService(&timestamp_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
                LOG(ERROR) << "Fail to add timestamp_service";
                return;
            }
            
            // 
            butil::EndPoint point;
            point = butil::EndPoint(butil::IP_ANY, rpc_port_);

            brpc::ServerOptions options;
            options.num_threads = 256;
            SET_BRPC_RDMA_OPTION(options, use_rdma);

            //启动 brpc Server
            if (server.Start(point,&options) != 0) {
                LOG(ERROR) << "Fail to start Server";
            }
            std::cout << "Remote Server Started at port " << rpc_port_ << std::endl;
            server.RunUntilAskedToQuit();
            exit(1);
        });
        t.detach();
        std::this_thread::sleep_for(std::chrono::seconds(1)); // wait for server to start
    }

    ~Server(){}

    void StartCollection() {
        if ((!hybrid_enabled_ && !page_cost_seconds_) || hybrid_thread_.joinable()) return;
        hybrid_thread_ = std::thread([this] {
            if (!hybrid_enabled_) {
                hybrid::CollectRequest request;
                hybrid::CollectReply reply;
                request.set_seconds(page_cost_seconds_);
                hybrid_collection_->Collect(nullptr, &request, &reply, nullptr);
                if (!reply.complete()) {
                    LOG(ERROR) << "Automatic page-cost collection failed: " << reply.error();
                    std::ofstream files("page_cost_files.txt", std::ios::app);
                    files << "ERROR\t" << reply.error() << '\n';
                }
                return;
            }
            hybrid::OptimizeReply reply;
            hybrid_collection_->Optimize(hybrid_request_, reply);
            if (hybrid_request_.train_only()) {
                const auto error = hybrid_collection_->PhaseBoundary(hybrid::PhaseBoundaryRequest::FINISH_TRAINING);
                if (!error.empty()) {
                    reply.set_complete(false);
                    reply.set_error(reply.error() + " failed to stop training: " + error);
                }
            }
            google::protobuf::util::JsonPrintOptions options;
            options.preserve_proto_field_names = true;
            std::string result;
            CHECK(google::protobuf::util::MessageToJsonString(reply, &result, options).ok());
            std::ofstream out("hybrid_reply.json");
            out << result << '\n';
            CHECK(out.good());
            LOG(INFO) << "Hybrid finished: complete=" << reply.complete()
                      << " selected_pages=" << reply.selected_pages() << " error=" << reply.error();
        });
    }
    void FinishCollection() {
        // All coordinators finished the workload. End an unfinished window rather
        // than calibrating the remaining stages against an idle cluster.
        hybrid_collection_->WorkloadFinished();
        if (hybrid_thread_.joinable()) hybrid_thread_.join();
    }

public:
    int rpc_port_;
    int meta_port_;
    std::vector<std::string> compute_node_ips_;
    std::vector<int> compute_node_ports_;
    uint32_t page_cost_seconds_ = 0;
    bool hybrid_enabled_ = false, has_prewarm_ = true;
    hybrid::OptimizeRequest hybrid_request_;
    std::unique_ptr<hybrid::CollectionCoordinatorImpl> hybrid_collection_;
    std::thread hybrid_thread_;

    page_table_service::PageTableServiceImpl* impl_;
};

// 主节点等待所有计算节点都连接上并完成注册，然后一起开始
// 连接的端口是 meta_port_
int socket_start_server(Server *server) {
    // 创建套接字
    int serverSocket = socket(AF_INET, SOCK_STREAM, 0);
    if(serverSocket < 0){
        perror("socket failed");
    }

    // The port can be used immediately after restart
    int on = 1;
    setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

    // 设置服务器地址和端口
    sockaddr_in serverAddress{};
    serverAddress.sin_family = AF_INET;
    serverAddress.sin_port = htons(server->meta_port_);
    serverAddress.sin_addr.s_addr = INADDR_ANY;

    // 绑定套接字到地址和端口
    if(bind(serverSocket, (struct sockaddr*)&serverAddress, sizeof(serverAddress)) < 0){
        perror("bind failed");
    }

    // 监听连接请求
    // listen 之后还需要 accept，5 就是已经 listen，但是还没 accept 的最大数量，后面再来就给它飞了
    if(listen(serverSocket, 5) < 0){
        perror("listen failed");
    }

    const int node_count = static_cast<int>(server->compute_node_ips_.size());
    CHECK_GT(node_count, 0);
    ComputeNodeCount = node_count;
    std::vector<int> clients(node_count);
    for (int& fd : clients) {
        fd = accept(serverSocket, nullptr, nullptr);
        PCHECK(fd >= 0);
        int hello = 0;
        CHECK_EQ(recv(fd, &hello, sizeof(hello), MSG_WAITALL), sizeof(hello));
        CHECK_EQ(hello, kClusterStartTag + node_count) << "incompatible compute node or member count";
    }
    // Every node has completed preload. Release them to reset statistics,
    // then wait for all acknowledgements before allowing workload execution.
    for (int fd : clients) CHECK_EQ(send(fd, "SYN-RESET", 9, 0), 9);
    for (int fd : clients) {
        char ack[3];
        CHECK_EQ(recv(fd, ack, 3, MSG_WAITALL), 3);
        CHECK_EQ(std::string(ack, 3), "ACK");
    }

    for (int fd : clients) {
        CHECK_EQ(send(fd, "TSO-BEGIN", 9, MSG_NOSIGNAL), 9);
        close(fd);
    }

    // 关闭套接字
    close(serverSocket);

    if (!server->has_prewarm_) server->StartCollection();

    return 0;
}

int socket_finish_server(Server *server) {
    // 创建套接字
    int serverSocket = socket(AF_INET, SOCK_STREAM, 0);
    if(serverSocket < 0){
        perror("socket failed");
    }

    // The port can be used immediately after restart
    int on = 1;
    setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

    // 设置服务器地址和端口
    sockaddr_in serverAddress{};
    serverAddress.sin_family = AF_INET;
    serverAddress.sin_port = htons(server->meta_port_);
    serverAddress.sin_addr.s_addr = INADDR_ANY;

    // 绑定套接字到地址和端口
    if(bind(serverSocket, (struct sockaddr*)&serverAddress, sizeof(serverAddress)) < 0){
        perror("bind failed");
    }

    // 监听连接请求
    if(listen(serverSocket, 5) < 0){
        perror("listen failed");
    }

    // In 2PC/mix benchmarks, completion and log drain are separate barriers.
    // Keep this listener open between them so no participant can terminate (or
    // stop storage) while another participant still has asynchronous Commit logs.
    bool drain_round = false;
    while (true) {
        bool needs_drain = false;
        bool prewarm = false;
        std::vector<int> clientSockets(server->compute_node_ips_.size());
        for (size_t i = 0; i < clientSockets.size(); ++i) {
            clientSockets[i] = accept(serverSocket, nullptr, nullptr);
            int count = 0;
            CHECK(recv(clientSockets[i], &count, sizeof(count), MSG_WAITALL) == sizeof(count));
            if (i == 0) prewarm = count == -2 * int(clientSockets.size());
            CHECK_EQ(count == -2 * int(clientSockets.size()), prewarm);
            if (prewarm) continue;
            if (count < 0) {
                CHECK(!drain_round);
                CHECK(-count == clientSockets.size());
                needs_drain = true;
            } else {
                CHECK(count == clientSockets.size());
            }
        }
        if (prewarm) {
            // All coordinators are idle; flush all nodes, then reset all statistics.
            for (const char* stage : {"SYN-FLUSH", "SYN-RESET"}) {
                for (int fd : clientSockets) CHECK_EQ(send(fd, stage, 9, 0), 9);
                for (int fd : clientSockets) {
                    char ack[3];
                    CHECK_EQ(recv(fd, ack, 3, MSG_WAITALL), 3);
                    CHECK_EQ(std::string(ack, 3), "ACK");
                }
            }
            for (int fd : clientSockets) {
                CHECK_EQ(send(fd, "SYN-BEGIN", 9, 0), 9);
                close(fd);
            }
            server->StartCollection();
            continue;
        }
        if (!drain_round) server->FinishCollection();
        for (int socket : clientSockets) {
            send(socket, "SYN-FINISH", 10, 0);
            close(socket);
        }
        drain_round = needs_drain;
        if (!drain_round) break;
    }

    // 关闭套接字
    close(serverSocket);

    return 0;
}

bool Run(){
    printf("====================================================================================================\n");
    printf("Type c to run another round, type q if you want to exit :)\n");
    while (true) {
        char ch = 0;
        if (scanf("%c", &ch) != 1) {
            return false;   // EOF / 读失败：非交互环境，直接结束，不空转
        }
        if (ch == 'q') {
            return false;
        } else if (ch == 'c') {
            return true;
        } else {
            printf("Type c to run another round, type q if you want to exit :)\n");
        }
        usleep(200000);
    }
}

int main(int argc, char* argv[]) {
    // 解析命令行参数
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    EnableFatalChecks();

    if (argc != 2){
        std::cerr << "Please Input Mode \n";
        std::cerr << "Mode : sql , ycsb , smallbank , tpcc , tatp , sysbench\n";
        std::cerr << "Example : ./remote_node sql\n";
        exit(-1);
    }

    std::string workload = std::string(argv[1]);

    std::string log_path = "LOG.log";
    if (std::ifstream(log_path)){
        std::remove(log_path.c_str());
    }

    ::logging::LoggingSettings log_setting;  // 创建LoggingSetting对象进行设置
    log_setting.log_file = log_path.c_str(); // 设置日志路径
    log_setting.logging_dest = logging::LOG_TO_FILE; // 设置日志写到文件，不写的话不生效
    ::logging::InitLogging(log_setting);     // 应用日志设置
    
    if(argc == 2){
        ComputeNodeCount = atoi(argv[1]);
    }

    int table_num;
    if (workload == "smallbank"){
        table_num = 2;
    }else if (workload == "tpcc"){
        table_num = 11;
    }else if (oltp::Enabled(workload)) {
        table_num = oltp::Tables(workload).size();
    }else if (workload == "ycsb"){
        table_num = 1;
    }else if (workload == "sql"){
        // TODO，暂时先这样
        table_num = 1;
    }else{
        std::cerr << "Please Input Mode \n";
        std::cerr << "Mode : sql , ycsb , smallbank , tpcc , tatp , sysbench\n";
        std::cerr << "Example : ./remote_node sql\n";
        exit(-1);
    }

    // 锁表已下放到各个计算节点，remote_server 不再持有 GlobalLockTable / GlobalValidTable，
    // 也不再从 storage_server 拉取 meta。
    (void)table_num;
    Server server;

    
    // 启动socket server
    socket_start_server(&server);
    std::cout << "Start, and wait compute nodes finish running workload..." << std::endl;
    socket_finish_server(&server);
    // 写入文件
    std::ofstream result_file("remote_server.txt");
    result_file << "immedia_transfer" << server.impl_->immedia_transfer << std::endl;
    if (workload == "sql") {
        bool run_next_round = Run();
        while (run_next_round) {
            socket_start_server(&server);
            std::cout << "Start, and wait compute nodes finish running workload..." << std::endl;
            socket_finish_server(&server);
            run_next_round = Run();
        }
    }
    return 0;
}
