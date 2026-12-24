# 这个文件的目的是，测试多种条件下的性能对比，能够实现多物理机上自动化的脚本运行
# 需要先在预定的机器的指定目录下，安装本项目，然后配置好环境，如 brpc，boost 等，编译通过后，再跑这个脚本

import os
import sys
import argparse
import time
import json
import shlex
import stat
import subprocess
import threading
import copy
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import logging
import hashlib
from pathlib import Path
from tools.benchmark import hybrid_rules
from tools.benchmark.report import (MVCC_COMPUTE_TIMINGS, MVCC_STORAGE_TIMINGS, MVCC_COUNT_KEYS,
                                    MVCC_NS_KEYS, UNDO_ACTIVITY, redact, fingerprint,
                                    write_stats)
import csv
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import fcntl
import io
import itertools
import math
import random
import re
from collections import deque
from tools.benchmark.report import atomic_text, atomic_json, result_complete, read_kv


# ==================== 实验配置：日常修改这里，然后直接运行 ====================
# 计算节点的编译优化级别，可填 O0、O1、O2，均保留 Debug 检查。
compile_opt_level = "O2"

# 运行方式：count 按每线程事务尝试数停止；time 按运行秒数停止。
run_mode = 'time'
run_seconds = 20               # time 模式下正式测量秒数（不含预热）
prewarm_seconds = 10           # 事务预热秒数；0 关闭预热
# TPS 固定每 2 秒输出一次。

# 每个计算节点的缓冲池。None 沿用 compute_node_config.json；也可在这里按页覆盖。
buffer_pool_size_pages = None       # 默认 500_000 页（约 1.91 GiB），数据、索引和 FSM 共享
undo_buffer_pool_size_pages = None  # 默认 1_310_720 页（5 GiB）

# 按 bench_names 的顺序跑负载，每组参数按 modes 顺序跑完。
modes = ['2pc-cornus']
# Add 'hybrid' to modes for one Fusion → Fixed calibration → optimized run.
# Use time mode; leave enough run_seconds for all windows plus search/publication (e.g. 60).
# One chosen distributed commit protocol for the entire Hybrid run.
# candidate_pages controls calibration. Search inherits it unless --search-pages is set.
_CALIBRATION_DEFAULTS = dict(calibration_hot_pages=False, calibration_home=False, min_home_samples=100)
hybrid_options = dict(protocol='2pc-cornus', baseline_seconds=5, calibration_seconds=5,
                      evaluation_seconds=5, random_fraction=0.5, seed=1,
                      exclude_storage_fetch=True, fix_all_page_keys=True,
                      candidate_pages=1000, group_size=8, beam_width=8, **_CALIBRATION_DEFAULTS)
bench_names = ['ycsb']
thread_num = 8
# YCSB 按每笔事务的操作数分配读写，SmallBank 按事务类型分配读写。
write_txn_ratios = [0.6]
local_ratios = [0.5]  # 普通负载
friend_local_ratios = [0.5]  # 首个对象和每个未选好友的位置独立选择本地或其他分区。
use_zipfian = True
zipfian_theta = [0.6]
# *-friend uses MP-Router's Fig. 6 settings, independently of the ID reuse window.
friend_zipfian_theta = [0.8]  # Fig. 4 SmallBank sweep: [0.1, 0.6, 0.8, 0.9, 1.1]
affinity_txn_ratios = [0.8]  # Fig. 6 sweep: [0, 0.2, 0.4, 0.6, 0.8, 1]
friend_seed = 42
friend_anchor_reuse_probs = [0.0]  # Per-worker reuse of the first object of a Friend request.
friend_anchor_reuse_window_size = 64
id_reuse_probs = [0.9]  # YCSB / SmallBank 记录 ID 复用概率；None = 沿用各自 JSON
id_reuse_window_size = 64         # 每个 worker 的 ID 复用窗口容量（LRU 中保留的不同 ID 数）
tx_hot_list = [90 , 50 , 10]  #热点访问比例
hybrid_skew_thresholds = [0.2]   # mix 模式下判断是否走 2PC 的偏斜阈值
hot_key_top_ns = [100]           # 热点 key 统计 Top-N
# count 模式下，每个工作线程的事务尝试数；time 模式忽略此上限。
attempt_num_by_bench = {
    "ycsb":10000,
    "smallbank": 100000,
    "tpcc": 10000,
    "tatp": 10000,
    "sysbench": 10000,
}
# 集群地址：直接在这里填各台机器，按列表顺序分配计算节点编号 0、1、2、3。
# storage_pool 和 remote_node 同机部署；运行时自动把这些地址写进各节点的 JSON。
# 节点数以此列表为准。RPC 端口按节点编号沿用 JSON，多余的忽略，缺少的从最大端口往后补。
compute_server_hostnames = ['172.16.208.3', '172.16.208.4', '172.16.208.5']
remote_server_host = '172.16.208.2'  # storage_pool 和 remote_node 所在的机器
use_rdma = True
wal_stream = False  # 默认使用同步 LogWrite；设为 True 可对照测试流式 WAL

workspace = str(Path(__file__).resolve().parent)
# 隔离压测运行目录：本仓库在这个路径下运行时，每个 case 使用临时目录和临时数据库，跑完清理。
# 换机器时改成对应路径；也可用 HYBRID_BENCHMARK_WORKSPACE 覆盖。
isolated_workspace = os.environ.get('HYBRID_BENCHMARK_WORKSPACE', '/data/workspace/Hybrid_Cloud_MP')
use_isolated_workspace = bool(isolated_workspace and Path(isolated_workspace).expanduser().resolve() == Path(workspace))

remote_workspace = '/usr/local/exper/Hybrid_Cloud_MP'
remote_build_dir = '/usr/local/exper/Hybrid_Cloud_MP/build'
# 结果根目录名，可用 RESULT_ROOT 切换（单节点实验用 result_single_node，避免与多节点同名 combo 混淆）
result_root_name = os.environ.get('RESULT_ROOT', 'result')

compute_server_build_dir = '/usr/local/exper/Hybrid_Cloud_MP/build/compute_server'
compute_default_ssh_port = int(os.environ.get('COMPUTE_SSH_PORT', 22))
compute_default_ssh_user = os.environ.get('COMPUTE_SSH_USER', 'root')
compute_default_ssh_passwd = os.environ.get('COMPUTE_SSH_PASS', '20001010@@HcY')

remote_server_port = int(os.environ.get('REMOTE_PORT', 22))
remote_server_user = os.environ.get('REMOTE_USER', 'root')
remote_server_passwd = os.environ.get('REMOTE_PASS', '20001010@@HcY')
remote_key_path = os.environ.get('REMOTE_KEY', None)

# ==================== 以下为实现代码，无需修改 ====================

logging.basicConfig(stream=sys.stdout, level=logging.INFO)
logging.getLogger("paramiko").setLevel(logging.WARNING)

# Planning works without Paramiko and never installs packages or contacts hosts.
paramiko = None
isolated_runtime = False
PAYMENT_WORKLOAD = 'smallbank-payment'
PPS_WORKLOAD = 'pps'
PPS_FIELDS = ('pps_products', 'pps_seed', 'pps_items', 'pps_external')
PPS_PARTS = 9000
PPS_PARTS_PER_PRODUCT = 6
TENANT_WORKLOAD = 'ycsb-tenant'
TENANT_BASE_FIELDS = ('tenant_shared_percent', 'tenant_seed')
TENANT_FIELDS = TENANT_BASE_FIELDS + ('tenant_write_pattern', 'tenant_write_local_percent')
TENANT_WRITE_PATTERNS = ('random', 'matched', 'single', 'split')
TENANT_ROWS = 28800
ID_REUSE_WORKLOADS = ('ycsb', 'smallbank', PAYMENT_WORKLOAD, TENANT_WORKLOAD)
CHAT_WORKLOAD = 'ycsb-friend-chat'
STABLE_CHAT_WORKLOAD = 'ycsb-friend-chat-stable'
CHAT_WORKLOADS = (CHAT_WORKLOAD, STABLE_CHAT_WORKLOAD)
CHAT_FIELDS = ('chat_session_ms', 'chat_active_users')
FRIEND_WORKLOADS = tuple(name + '-friend' for name in attempt_num_by_bench)
AFFINITY_WORKLOADS = FRIEND_WORKLOADS + CHAT_WORKLOADS
ANCHOR_FIELDS = ('friend_anchor_reuse_prob', 'friend_anchor_reuse_window_size')
WORKLOADS = tuple(attempt_num_by_bench) + (PAYMENT_WORKLOAD, TENANT_WORKLOAD, PPS_WORKLOAD) + AFFINITY_WORKLOADS


def base_workload(name):
    if name == PAYMENT_WORKLOAD:
        return 'smallbank'
    return 'ycsb' if name in CHAT_WORKLOADS or name in (TENANT_WORKLOAD, PPS_WORKLOAD) else name.removesuffix('-friend')


def load_ssh_dependency():
    global paramiko
    if paramiko is None:
        try:
            import paramiko as module
        except ImportError:
            sys.path.insert(0, str(Path(__file__).resolve().parent / 'third_party'))
            import paramiko as module
        paramiko = module


def load_compute_config():
    """Use the same cluster addresses for SSH, the case plan and deployed nodes."""
    config_path = Path(workspace, 'config', 'compute_node_config.json')
    config_data = json.loads(config_path.read_text())
    for pages in (buffer_pool_size_pages, undo_buffer_pool_size_pages):
        if pages is not None and (type(pages) is not int or not 1 <= pages <= 2**31 - 1):
            raise ValueError('Buffer pool sizes must be positive 32-bit page counts')
    if buffer_pool_size_pages is not None:
        config_data['buffer_pool_size'] = f'{buffer_pool_size_pages * 4}kB'  # 4 KiB per page
    if undo_buffer_pool_size_pages is not None:
        config_data['undo_buffer_pool_size_pages'] = undo_buffer_pool_size_pages
    config_data['use_rdma'] = use_rdma
    config_data['wal_stream'] = wal_stream
    nodes = config_data.setdefault('remote_compute_nodes', {})
    nodes['remote_compute_node_ips'] = list(compute_server_hostnames)
    count = len(compute_server_hostnames)
    ports = nodes.get('remote_compute_node_port', [])[:count]
    if any(type(port) is not int or not 1 <= port <= 65535 for port in ports):
        raise ValueError('Compute RPC ports must be integers between 1 and 65535')
    if len(ports) < count:
        start = max(ports) + 1 if ports else 28688
        stop = start + count - len(ports)
        if stop > 65536:
            raise ValueError('Generated compute RPC port exceeds 65535')
        ports.extend(range(start, stop))
    nodes['remote_compute_node_port'] = ports
    config_data['remote_server_nodes']['remote_server_node_ips'] = [remote_server_host]
    config_data['remote_storage_nodes']['remote_storage_node_ips'] = [remote_server_host]
    return config_data


def load_compute_server_ssh_config():
    config_data = load_compute_config()
    remote_compute_nodes = config_data.get('remote_compute_nodes', {})
    hostnames = remote_compute_nodes.get('remote_compute_node_ips', [])
    if not isinstance(hostnames, list) or len(hostnames) == 0:
        raise ValueError("compute_server_hostnames is empty")
    node_count = len(hostnames)

    def normalize(raw_values, default_value, cast_fn):
        if isinstance(raw_values, list):
            if len(raw_values) == 1:
                return [cast_fn(raw_values[0]) for _ in range(node_count)]
            return [cast_fn(raw_values[i] if i < len(raw_values) else default_value)
                    for i in range(node_count)]
        return [cast_fn(default_value) for _ in range(node_count)]

    ssh_ports = normalize(remote_compute_nodes.get('remote_compute_node_ssh_ports', []), compute_default_ssh_port, int)
    ssh_users = normalize(remote_compute_nodes.get('remote_compute_node_ssh_usernames', []), compute_default_ssh_user, str)
    ssh_passwords = normalize(remote_compute_nodes.get('remote_compute_node_ssh_passwords', []), compute_default_ssh_passwd, str)
    return hostnames, ssh_ports, ssh_users, ssh_passwords

def resolve_attempt_num(bench_name: str) -> int:
    bench_name = base_workload(bench_name)
    if bench_name in attempt_num_by_bench:
        return int(attempt_num_by_bench[bench_name])
    raise ValueError(f"unsupported bench_name for attempt_num: {bench_name}")

def run_settings():
    """Fingerprint the source/config used to plan a run, excluding credentials."""
    config = {p.name: redact(json.loads(p.read_text()))
              for p in sorted(Path(workspace, 'config').glob('*.json')) if p.name != hybrid_rules.RULE_FILE}
    config['compute_node_config.json'] = redact(load_compute_config())
    config['compute_node_config.json']['hybrid_pipeline'] = copy.deepcopy(hybrid_options)
    source = hashlib.sha256()
    for directory in ('core', 'compute_server', 'storage_server', 'remote_server', 'common', 'workload'):
        for p in sorted(Path(workspace, directory).rglob('*')):
            if p.is_file() and (p.suffix in ('.h', '.cc', '.proto') or p.name == 'CMakeLists.txt') and '.pb.' not in p.name:
                source.update(str(p.relative_to(workspace)).encode())
                source.update(p.read_bytes())
    for name in ('CMakeLists.txt', 'config.h'):
        source.update(Path(workspace, name).read_bytes())
    revision = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=workspace,
                              capture_output=True, text=True).stdout.strip() or 'unknown'
    return dict(config=config, compile_opt_level=compile_opt_level, code_revision=revision, source_fingerprint=source.hexdigest(),
                storage_final_replay='snapshot',
                storage_prewarm_replay='overlap' if use_isolated_workspace else 'drain',
                modes=modes, bench_names=bench_names, thread_num=thread_num,
                local_ratios=local_ratios, friend_local_ratios=friend_local_ratios,
                write_txn_ratios=write_txn_ratios,
                use_zipfian=use_zipfian, zipfian_theta=zipfian_theta, tx_hot_list=tx_hot_list,
                id_reuse_probs=id_reuse_probs, id_reuse_window_size=id_reuse_window_size,
                friend_zipfian_theta=friend_zipfian_theta, affinity_txn_ratios=affinity_txn_ratios,
                friend_seed=friend_seed,
                friend_anchor_reuse_probs=friend_anchor_reuse_probs,
                friend_anchor_reuse_window_size=friend_anchor_reuse_window_size,
                hybrid_skew_thresholds=hybrid_skew_thresholds, hot_key_top_ns=hot_key_top_ns,
                attempts=attempt_num_by_bench, run_mode=run_mode,
                run_seconds=run_seconds, prewarm_seconds=prewarm_seconds)

def load_cluster_deploy_hosts():
    config_data = load_compute_config()
    host_list = []
    seen = set()

    def append_host(host):
        if host and host not in seen:
            seen.add(host)
            host_list.append(host)

    for host in compute_server_hostnames:
        append_host(host)
    append_host(remote_server_host)

    remote_storage_nodes = config_data.get('remote_storage_nodes', {})
    for host in remote_storage_nodes.get('remote_storage_node_ips', []):
        append_host(host)

    return host_list

def bootstrap_cluster():
    deploy_hosts = load_cluster_deploy_hosts()
    if not deploy_hosts:
        raise ValueError("no deploy hosts found from config")

    deploy_user = os.environ.get('DEPLOY_SSH_USER', remote_server_user)
    deploy_passwd = os.environ.get('DEPLOY_SSH_PASS', remote_server_passwd)
    remote_parent_dir = os.environ.get('REMOTE_PROJECT_PARENT', '/usr/local/exper')
    remote_project_dir = os.path.join(remote_parent_dir, 'Hybrid_Cloud_MP')
    config_data = load_compute_config()
    host_port_map = {}
    for idx, host in enumerate(compute_server_hostnames):
        if idx < len(compute_server_ports):
            host_port_map[host] = int(compute_server_ports[idx])
    host_port_map[remote_server_host] = remote_server_port
    remote_storage_nodes = config_data.get('remote_storage_nodes', {})
    storage_hosts = set(remote_storage_nodes.get('remote_storage_node_ips', []))
    storage_ssh_ports = remote_storage_nodes.get('remote_storage_node_ssh_ports', [])
    if isinstance(storage_ssh_ports, list):
        for idx, host in enumerate(remote_storage_nodes.get('remote_storage_node_ips', [])):
            if idx < len(storage_ssh_ports):
                host_port_map[host] = int(storage_ssh_ports[idx])

    def run_parallel_hosts(hosts, worker, phase):
        errors = []
        lock = threading.Lock()
        threads = []
        logging.info(f"phase start: {phase}")

        def task(host):
            try:
                t0 = time.time()
                worker(host)
                cost = time.time() - t0
                logging.info(f"{phase} done: {host} ({cost:.2f}s)")
            except Exception as e:
                with lock:
                    errors.append(f"{host}: {e}")

        for host in hosts:
            t = threading.Thread(target=task, args=(host,))
            t.start()
            threads.append(t)
        for t in threads:
            t.join()
        if errors:
            raise RuntimeError(f"{phase} failed: {'; '.join(errors)}")
        logging.info(f"phase done: {phase}")

    def run_deploy(command, *, check):
        if deploy_passwd:
            return subprocess.run(['sshpass', '-e', *command], check=check,
                                  env=dict(os.environ, SSHPASS=deploy_passwd))
        return subprocess.run(command, check=check)

    def cleanup_host(host):
        ssh_port = host_port_map.get(host, 22)
        pre_kill_cmd = [
            "ssh", "-p", str(ssh_port), "-o", "StrictHostKeyChecking=no",
            f"{deploy_user}@{host}",
            "bash -lc 'pkill -f compute_server >/dev/null 2>&1 || true; pkill -f remote >/dev/null 2>&1 || true; pkill -f storage >/dev/null 2>&1 || true'"
        ]
        cleanup_cmd = [
            "ssh", "-p", str(ssh_port), "-o", "StrictHostKeyChecking=no",
            f"{deploy_user}@{host}",
            f"rm -rf {remote_project_dir}"
        ]
        run_deploy(pre_kill_cmd, check=False)
        logging.info(f"cleanup remote project start: {host}")
        run_deploy(cleanup_cmd, check=True)

    def copy_host(host):
        ssh_port = host_port_map.get(host, 22)
        run_deploy([
            "ssh", "-p", str(ssh_port), "-o", "StrictHostKeyChecking=no",
            f"{deploy_user}@{host}",
            f"mkdir -p {shlex.quote(remote_parent_dir)}"
        ], check=True)
        copy_cmd = [
            "rsync", "-a", "--exclude=._*", "--exclude=.DS_Store",
            "--exclude=/build", "--exclude=/result*/", "--exclude=/.git/",
            "-e", f"ssh -p {ssh_port} -o StrictHostKeyChecking=no",
            workspace + "/",
            f"{deploy_user}@{host}:{remote_project_dir}/"
        ]
        logging.info(f"copy project to remote start: {host}")
        run_deploy(copy_cmd, check=True)

    def build_host(host):
        ssh_port = host_port_map.get(host, 22)
        build_cmd = storage_build_cmd if host in storage_hosts else default_build_cmd
        logging.info(f"build remote project start: {host}")
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            client.connect(hostname=host, port=ssh_port, username=deploy_user, password=deploy_passwd, timeout=30, banner_timeout=60)
            stdin, stdout, stderr = client.exec_command(build_cmd + " 2>&1")
            output = stdout.read().decode('utf-8', errors='replace')
            exit_status = stdout.channel.recv_exit_status()
            if exit_status != 0:
                raise RuntimeError(f"remote build failed, exit={exit_status}, output={output[-8000:]}")
        finally:
            client.close()

    configure_cmd = (f"rm -rf {shlex.quote(remote_build_dir)} && "
                     f"cmake -S {shlex.quote(remote_project_dir)} -B {shlex.quote(remote_build_dir)}")
    build_cmd = f"cmake --build {shlex.quote(remote_build_dir)} -j8 --target"
    default_build_cmd = f"{configure_cmd} {compute_opt_arg()} && {build_cmd} compute_server"
    storage_build_cmd = f"{configure_cmd} && {build_cmd} storage_pool remote_node"
    run_parallel_hosts(deploy_hosts, cleanup_host, "cleanup")
    run_parallel_hosts(deploy_hosts, copy_host, "copy")
    run_parallel_hosts(deploy_hosts, build_host, "build")


def ssh_client(host, port , user, passwd):
    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        if remote_key_path and os.path.exists(remote_key_path):
            key = paramiko.RSAKey.from_private_key_file(remote_key_path)
            c.connect(hostname=host, port=port, username=user, pkey=key, timeout=10)
        else:
            c.connect(hostname=host, port=port, username=user, password=passwd, timeout=10)
    except paramiko.ssh_exception.AuthenticationException:
        logging.error(f'SSH authentication failed for {user}@{host}:{port}. Check the SSH credentials in the script configuration.')
        raise
    except Exception as e:
        logging.error(f'SSH connection to {host}:{port} failed: {e}')
        raise
    return c

def ssh_exec(client, cmds, verbose=True):
    outs = []       #存储每个命令的执行结果(输出)
    for cmd in cmds:
        stdin, stdout, stderr = client.exec_command(cmd)
        try:
            out = stdout.read().decode()
            err = stderr.read().decode()
            if verbose:
                logging.info(out.strip())
                if err.strip():
                    logging.info(err.strip())
            outs.append((out, err))
        finally:
            try:
                stdin.close()
                stdout.close()
                stderr.close()
            except Exception:
                pass
    return outs

def sftp_put(client, local_path, remote_path):
    import os, posixpath
    if not os.path.exists(local_path):
        logging.error(f"Local missing: {local_path}")
        raise FileNotFoundError(local_path)
    remote_dir = posixpath.dirname(remote_path)
    try:
        ssh_exec(client, [f"mkdir -p {remote_dir}"], verbose=False)
    except Exception as e:
        logging.error(f"Remote mkdir failed for {remote_dir}: {e}")
    try:
        sftp = client.open_sftp()
        try:
            sftp.put(local_path, remote_path)
        finally:
            sftp.close()
    except Exception as e:
        logging.error(f"sftp_put failed local={local_path} remote={remote_path} err={e}")
        try:
            ssh_exec(client, [f"ls -ld {remote_dir}", f"ls -l {remote_path}"], verbose=True)
        except Exception:
            pass
        raise

def sftp_get(client, remote_path, local_path):
    sftp = client.open_sftp()
    sftp.get(remote_path, local_path)
    sftp.close()


def set_commit_variant(config, mode):
    if mode not in ('2pc', '2pc-cornus', '2pc-cornus-opt', 'mix', 'hybrid'):
        return
    variant = (config['hybrid_pipeline']['protocol'] if mode == 'hybrid'
               else '2pc-cornus' if mode == 'mix' else mode)
    if mode == 'mix' and (config.get('hybrid_cost_model') or {}).get('enabled', 0) == 1:
        variant = '2pc'  # The online cost model is calibrated for baseline 2PC.
    config['local_compute_node']['two_pc_variant'] = variant
    config['local_compute_node']['cornus_prepare_commit'] = int(variant == '2pc-cornus-opt')


def case_configs(configs, case, mode, node):
    # Build final files from the immutable plan snapshot. Storage keeps its
    # dataset configuration, compute nodes get their own workload parameters.
    files = copy.deepcopy({k: v for k, v in configs.items() if k != hybrid_rules.RULE_FILE})
    compute = files['compute_node_config.json']
    local = compute['local_compute_node']
    local['txn_system'] = {'eager': 0, 'lazy': 1, '2pc': 2, '2pc-cornus': 2,
                           '2pc-cornus-opt': 2, 'single': 3, 'mix': 4, 'hybrid': 4}[mode]
    local['hybrid_enabled'] = mode == 'hybrid'
    if mode == 'hybrid':
        # Snapshots from before these options existed used both legacy paths.
        compute['hybrid_pipeline'].setdefault('exclude_storage_fetch', False)
        compute['hybrid_pipeline'].setdefault('fix_all_page_keys', False)
        if hybrid_rules.RULE_FILE in configs:
            rules = configs[hybrid_rules.RULE_FILE][str(case['case_id'])]
            files[hybrid_rules.RULE_FILE] = copy.deepcopy(rules)
            compute['hybrid_pipeline'].update(load_rules=True, rule_version=rules['version'],
                                              fix_all_page_keys=rules['fix_all_page_keys'])
    local.pop('friend_local_ratio', None)
    set_commit_variant(compute, mode)
    for key in ('run_mode', 'run_seconds', 'prewarm_seconds'):
        local['benchmark_' + key] = case[key]
    if case['workload'] == PPS_WORKLOAD:
        # The plan contains one catalog. Smaller trials always use its prefix,
        # including on the storage node that loads the immutable product rows.
        ycsb = files['ycsb_config.json']['ycsb']
        products = case['pps_products']
        if (any(ycsb.get(k) != case.get(k) for k in PPS_FIELDS if k != 'pps_products')
                or len(ycsb['pps_catalog']) < products):
            raise ValueError('PPS catalog does not match this case')
        ycsb.update(num_record=PPS_PARTS + products, pps_products=products,
                    pps_catalog=ycsb['pps_catalog'][:products])
    if node is None:
        return files
    local['machine_id'] = node
    for key in ('hybrid_skew_threshold', 'hot_key_top_n'):
        compute[key] = case[key]
    bench = base_workload(case['workload'])
    workload = files[bench + '_config.json'][bench]
    if case['workload'] == PAYMENT_WORKLOAD:
        workload['payment_only'] = 1
    elif bench == 'smallbank':
        workload.pop('payment_only', None)
    if case['workload'] == TENANT_WORKLOAD:
        workload.pop('tenant_write_pattern', None)
        workload.pop('tenant_write_local_percent', None)
        workload.update({k: case[k] for k in TENANT_FIELDS if k in case})
        writes = round(case['write_txn_ratio'] * 100)
        workload.update(read_percent=100 - writes, write_percent=writes)
    if case['workload'] in CHAT_WORKLOADS:
        workload.update(chat_session_ms=case['chat_session_ms'],
                        chat_active_users=list(map(int, case['chat_active_users'].split('+'))))
        if case['workload'] == STABLE_CHAT_WORKLOAD:
            workload['chat_stable'] = 1
        else:
            workload.pop('chat_stable', None)
    if case['workload'] in AFFINITY_WORKLOADS:
        local['affinity_txn_ratio'] = case['affinity_txn_ratio']
        local['friend_seed'] = case['friend_seed']
        if case['local_ratio'] is not None:
            local['friend_local_ratio'] = case['local_ratio']
        if case.get('friend_anchor_reuse_prob') is not None:
            local.update({key: case[key] for key in ANCHOR_FIELDS})
        if bench in ID_REUSE_WORKLOADS:
            workload['id_reuse_prob'] = 0.0
    workload['attempted_num'] = case['attempts']
    workload['use_zipfian'] = int(case['access_pattern'] == 'theta')
    if workload['use_zipfian']:
        workload['zipf_theta'] = case['pattern_value']
    elif bench != 'tpcc' and case['access_pattern'] == 'txhot':
        field = {'smallbank': 'num_hot_rate', 'ycsb': 'TX_HOT'}.get(bench, 'hot_percent')
        workload[field] = int(case['pattern_value'])
    if bench == 'tatp':
        workload['key_distribution'] = 'system'
    for key in ('id_reuse_prob', 'id_reuse_window_size'):
        if case.get(key) is not None:
            workload[key] = case[key]
    return files


def hybrid_context(configs, case):
    return hybrid_rules.context(case, case_configs(configs, case, 'hybrid', 0), base_workload(case['workload']))


def distribute_case_configs(configs, case, mode):
    endpoints = list(zip(compute_server_hostnames, compute_server_ports,
                         compute_server_usernames, compute_server_passwords))
    targets = [(endpoint, i) for i, endpoint in enumerate(endpoints)]
    storage = (remote_server_host, remote_server_port, remote_server_user, remote_server_passwd)
    if not any(endpoint[:2] == storage[:2] for endpoint in endpoints):
        targets.append((storage, None))

    def upload(target):
        endpoint, node = target
        directory = os.path.join(remote_workspace, 'config')
        with closing(ssh_client(*endpoint)) as client:
            ssh_exec(client, [f"mkdir -p {shlex.quote(directory)}"], verbose=False)
            with client.open_sftp() as sftp:
                for name, config in case_configs(configs, case, mode, node).items():
                    path = os.path.join(directory, name)
                    content = json.dumps(config, indent=2) + '\n'
                    with sftp.open(path, 'w') as out:
                        out.write(content)
                    if name == hybrid_rules.RULE_FILE:
                        with sftp.open(path, 'rb') as source:
                            if source.read() != content.encode():
                                raise RuntimeError(f'Hybrid rule transfer failed at {endpoint[0]}')

    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        list(pool.map(upload, targets))


def rebuild_compute_server(client, build_dir):
    cmds = [
        f"cd {build_dir} && cmake .. {compute_opt_arg()}",
        f"cd {build_dir} && make -j14"
    ]
    ssh_exec(client, cmds , verbose=True)

def kill_remote_services(client, build_dir):
    cmds = [
        f"pkill -f remote_node || true",
        f"pkill -f storage_pool || true"
    ]
    ssh_exec(client, cmds, verbose=False)

# 检查服务名为 name 的服务有没有真的跑起来
def check_service_running(client, name):
    stdin, stdout, stderr = client.exec_command(f"pgrep {name}")
    try:
        out = stdout.read().decode().strip()
        return out != ''
    finally:
        try:
            stdin.close()
            stdout.close()
            stderr.close()
        except Exception:
            pass

def remote_file_contains(client, file_path, keyword):
    cmd = f"test -f {shlex.quote(file_path)} && grep -Fq -- {shlex.quote(keyword)} {shlex.quote(file_path)}"
    stdin, stdout, stderr = client.exec_command(cmd)
    try:
        return stdout.channel.recv_exit_status() == 0
    finally:
        try:
            stdin.close()
            stdout.close()
            stderr.close()
        except Exception:
            pass

def read_remote_file_tail(client, file_path, lines=80):
    cmd = f"if test -f {shlex.quote(file_path)}; then tail -n {int(lines)} {shlex.quote(file_path)}; fi"
    stdin, stdout, stderr = client.exec_command(cmd)
    try:
        out = stdout.read().decode('utf-8', errors='ignore')
        return out
    finally:
        try:
            stdin.close()
            stdout.close()
            stderr.close()
        except Exception:
            pass

def wait_remote_log_keyword(client, file_path, keyword, timeout_sec=90, poll_interval_sec=1):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        if remote_file_contains(client, file_path, keyword):
            return True
        time.sleep(poll_interval_sec)
    return False

def check_case_space(*directories):
    if isolated_runtime:
        from tools.benchmark.aliyun_runtime import check_space
        for directory in directories:
            check_space(directory)


def wait_remote_services_ready(client, storage_log, remote_log, timeout_sec=180, poll_interval_sec=1,
                               reuse_wal_files=False):
    storage_keyword = "Storage Server Start Over , Ready For Connect...."
    remote_keyword = "Remote Server Started at port 31508"
    deadline = time.time() + timeout_sec
    last_report_ts = time.time()
    claim_deadline = time.monotonic() + 30
    while time.time() < deadline:
        check_case_space(Path(storage_log).parent)
        if reuse_wal_files and time.monotonic() >= claim_deadline:
            from tools.benchmark.aliyun_runtime import check_wal_writer
            check_wal_writer(Path(storage_log).parent)
        storage_ready = remote_file_contains(client, storage_log, storage_keyword)
        remote_ready = remote_file_contains(client, remote_log, remote_keyword)
        if storage_ready and remote_ready:
            return True, True
        now = time.time()
        if now - last_report_ts >= 5:
            logging.info(
                f"Waiting remote ready... storage_ready={storage_ready} remote_ready={remote_ready}"
            )
            last_report_ts = now
        time.sleep(poll_interval_sec)
    storage_ready = remote_file_contains(client, storage_log, storage_keyword)
    remote_ready = remote_file_contains(client, remote_log, remote_keyword)
    return storage_ready, remote_ready

def launch_remote_background(cmd, name):
    c = ssh_client(remote_server_host, remote_server_port, remote_server_user, remote_server_passwd)
    try:
        stdin, stdout, stderr = c.exec_command(cmd, timeout=10)
        time.sleep(0.2)
        if stdout.channel.exit_status_ready():
            exit_code = stdout.channel.recv_exit_status()
            err = ""
            if stderr.channel.recv_stderr_ready():
                try:
                    err = stderr.channel.recv_stderr(4096).decode('utf-8', errors='ignore')
                except Exception:
                    err = ""
            if exit_code != 0:
                logging.error(f"launch {name} failed with code={exit_code}, err={err}")
                return False
        try:
            stdin.close()
            stdout.close()
            stderr.close()
        except Exception:
            pass
        return True
    finally:
        c.close()

# 启动 remote_sver 和 storage_server
def start_remote_services_checked(client, primary_build_dir, workload_name, fallback_build_dir=None,
                                  wal_batch_trace=None, final_replay='drain', reuse_wal_files=False,
                                  prewarm_replay='drain'):
    if reuse_wal_files and not isolated_runtime:
        raise ValueError('WAL reuse requires the isolated benchmark runtime')
    if not isolated_runtime:
        ssh_exec(client, ["pkill -f remote_node"], verbose=True)
        ssh_exec(client, ["pkill -f storage_pool"], verbose=True)
        logging.info('Close Remote Service Success')
        time.sleep(1)

    storage_log = f"{primary_build_dir}/storage_server/storage_boot.log"
    remote_log = f"{primary_build_dir}/remote_server/remote_boot.log"
    ssh_exec(client, [f"rm -f {storage_log}", f"rm -f {remote_log}"], verbose=False)
    # A missing snapshot must never be mistaken for the previous trial's stats.
    ssh_exec(client, [f"rm -f {shlex.quote(primary_build_dir + '/storage_server/storage_timing_stats.txt')}"], verbose=False)

    if final_replay not in ('snapshot', 'drain'):
        raise ValueError(f'Unknown storage shutdown policy: {final_replay}')
    if prewarm_replay not in ('drain', 'overlap') or (prewarm_replay == 'overlap' and not isolated_runtime):
        raise ValueError('Replay overlap requires an isolated benchmark')
    storage_program = ['env', f'HYBRID_BENCHMARK_OVERLAP_REPLAY={int(prewarm_replay == "overlap")}', f'HYBRID_BENCHMARK_SKIP_FINAL_REPLAY={int(final_replay == "snapshot")}']
    # Diagnostic isolation switch. When set by an experiment runner, stop the
    # background WAL replay a fixed time after the measurement reset. The WAL
    # writer stays active, so this only removes replay interference from the
    # later window and preserves LSN allocation.
    stop_replay_after_ms = os.environ.get('HYBRID_BENCHMARK_STOP_REPLAY_AFTER_MS')
    if stop_replay_after_ms:
        storage_program.append(f'HYBRID_BENCHMARK_STOP_REPLAY_AFTER_MS={stop_replay_after_ms}')
    if wal_batch_trace is not None:
        storage_program.append(f'HYBRID_WAL_BATCH_TRACE={wal_batch_trace}')
    storage_program.extend(['./storage_pool', workload_name])
    if reuse_wal_files:
        storage_program.append('--reuse-wal-files')
    cleanup = '' if reuse_wal_files else 'rm -f LOG_FILE LOG_FILE_[0-9]* && '
    storage_start = (f"cd {shlex.quote(primary_build_dir + '/storage_server')} && "
                     f"{cleanup}nohup {shlex.join(storage_program)} "
                     f"> {shlex.quote(storage_log)} 2>&1 < /dev/null &")
    cmd_storage = shlex.join(['bash', '-lc', storage_start])
    cmd_remote = (
        f"bash -lc 'cd {shlex.quote(primary_build_dir)}/remote_server && "
        f"nohup ./remote_node {shlex.quote(workload_name)} "
        f"> {shlex.quote(remote_log)} 2>&1 < /dev/null &'"
    )
    
    logging.info(f"Storage Command: {cmd_storage}")
    logging.info(f"Remote Command: {cmd_remote}")

    logging.info("Launching storage_pool ...")
    storage_started = launch_remote_background(cmd_storage, "storage_pool")
    logging.info("Launching remote_node ...")
    remote_started = launch_remote_background(cmd_remote, "remote_node")
    if not storage_started or not remote_started:
        logging.error("failed to launch remote background services")
        exit(-1)
    logging.info("Remote services launch command sent, waiting for ready keywords...")

    storage_ready, remote_ready = wait_remote_services_ready(
        client,
        storage_log,
        remote_log,
        reuse_wal_files=reuse_wal_files,
        timeout_sec=1800  # Increase timeout to 30 minutes for large data generation
    )

    if not storage_ready:
        storage_tail = read_remote_file_tail(client, storage_log, lines=120)
        logging.warning(f"storage_pool ready keyword not found in {storage_log} after 1800s, continuing anyway.\n{storage_tail}")
    if not remote_ready:
        remote_tail = read_remote_file_tail(client, remote_log, lines=120)
        logging.warning(f"remote_node ready keyword not found in {remote_log} after 1800s, continuing anyway.\n{remote_tail}")
    
    # 检查是否启动成功
    ok_storage = check_service_running(client, "storage_pool")
    ok_remote = check_service_running(client, "remote_node")
    
    if not ok_storage:
        logging.error("storage_pool failed to start")
        exit(-1)
    if not ok_remote:
        logging.error("remote_node failed to start")
        exit(-1)
    if not storage_ready or not remote_ready:
        logging.warning("remote services process exists but startup ready keywords not observed, proceeding as processes are running")
        
    return True

def kill_compute(client):
    ssh_exec(client, ["pkill -f compute_server"], verbose=False)

def ensure_compute_killed(client):
    if not isolated_runtime:
        ssh_exec(client, ["pkill compute_server"], verbose=False)

def remove_remote_compute_outputs(client, build_dir):
    compute_dir = os.path.join(build_dir, "compute_server")
    ssh_exec(client, [f"rm -f {compute_dir}/result.txt {compute_dir}/page_hold.tsv {compute_dir}/page_cost.tsv {compute_dir}/page_cost_prewarm.tsv"], verbose=False)

def remove_remote_compute_logs(client, build_dir):
    compute_dir = os.path.join(build_dir, "compute_server")
    ssh_exec(client, [f"rm -f {compute_dir}/computeserver.log*"], verbose=False)

def remove_local_compute_logs():
    compute_dir = os.path.join(workspace, "build", "compute_server")
    if not os.path.isdir(compute_dir):
        return
    for file_name in os.listdir(compute_dir):
        if not file_name.startswith("computeserver.log"):
            continue
        file_path = os.path.join(compute_dir, file_name)
        try:
            os.remove(file_path)
        except FileNotFoundError:
            pass
        except Exception as e:
            logging.warning(f"remove local compute log failed: {file_path}, err={e}")

def cleanup_compute_logs_all_nodes(build_dir):
    for i, host in enumerate(compute_server_hostnames):
        client = None
        try:
            client = ssh_client(host, compute_server_ports[i], compute_server_usernames[i], compute_server_passwords[i])
            remove_remote_compute_logs(client, build_dir)
        except Exception as e:
            logging.warning(f"cleanup remote compute logs failed: node={i} host={host} err={e}")
        finally:
            if client:
                client.close()
    if not isolated_runtime:
        remove_local_compute_logs()

def collect_compute_debug_snapshot(client, build_dir):
    compute_dir = os.path.join(build_dir, "compute_server")
    cmd = (
        "bash -lc '"
        "echo \"==== pgrep compute_server ====\"; "
        "pgrep -af compute_server || true; "
        "echo \"==== top compute threads ====\"; "
        "PIDS=$(pgrep -d, compute_server || true); "
        "if [ -n \"$PIDS\" ]; then top -b -n1 -H -p \"$PIDS\" | head -n 80; fi; "
        "for p in $(pgrep compute_server); do "
        "echo \"==== pid:$p state ====\"; "
        "cat /proc/$p/wchan 2>/dev/null || true; "
        "echo \"==== pid:$p stack ====\"; "
        "cat /proc/$p/stack 2>/dev/null || true; "
        "if command -v gdb >/dev/null 2>&1; then "
        "echo \"==== pid:$p gdb bt (short) ====\"; "
        "timeout 15s gdb -q -batch -p $p -ex \"set pagination off\" -ex \"info threads\" -ex \"thread apply all bt 8\" 2>/dev/null | head -n 260; "
        "fi; "
        "done; "
        f"echo \"==== ls {compute_dir} ====\"; ls -l {compute_dir} || true; "
        f"echo \"==== tail compute stdout log ====\"; tail -n 80 {compute_dir}/compute_server_*.out 2>/dev/null || true; "
        "'"
    )
    stdin, stdout, stderr = client.exec_command(cmd, timeout=30)
    out = stdout.read().decode(errors='replace')
    err = stderr.read().decode(errors='replace')
    return out + ("\n" + err if err else "")

def start_compute_blocking(client, build_dir, args, log_path, compute_output, cancel_event=None):
    compute_dir = os.path.join(build_dir, "compute_server")
    trace = "HYBRID_TRACE_YES=1 " if os.getenv("HYBRID_TRACE_YES") == "1" else ""
    inner = (f"set -o pipefail; cd {shlex.quote(compute_dir)} && "
             f"{trace}./compute_server {args} 2>&1 | tee {shlex.quote(log_path)}")
    stdin, stdout, stderr = client.exec_command('bash -lc ' + shlex.quote(inner))
    out_buf, err_buf = deque(maxlen=256), deque(maxlen=256)
    pending_line = ''
    def consume(chunk):
        nonlocal pending_line
        out_buf.append(chunk)
        compute_output.write(chunk)
        compute_output.flush()
        lines = (pending_line + chunk).split('\n')
        pending_line = lines.pop()
        for line in lines:
            if line.startswith('[Benchmark drain]'):
                logging.info('%s', line)
    while not stdout.channel.exit_status_ready():
        if cancel_event is not None and cancel_event.is_set():
            ensure_compute_killed(client)
            raise RuntimeError('Another node failed; cancelled this case on all nodes')
        if stdout.channel.recv_ready():
            consume(stdout.channel.recv(4096).decode(errors='replace'))
        if stderr.channel.recv_ready():
            err_buf.append(stderr.channel.recv(4096).decode(errors='replace'))
        time.sleep(0.2)
    consume(stdout.read().decode(errors='replace'))
    out = ''.join(out_buf).strip()
    err = (''.join(err_buf) + stderr.read().decode(errors='replace')).strip()
    exit_code = stdout.channel.recv_exit_status()

    logging.info(f'Compute Server {args} exit with {exit_code}')

    if exit_code != 0:
        if out:
            logging.error(f"STDOUT:\n{out}")
        if err:
            logging.error(f"STDERR:\n{err}")
    else:
        # 成功时也可以选择打印部分日志，或者保持静默
        if err:
            logging.warning(f"STDERR (warning):\n{err}")
    return exit_code, out, err

def wait_compute_finish(client, timeout_sec, build_dir):
    return True

def fetch_runtime_logs(client, node_idx, result_base_dir, build_dir):
    node_dir = Path(result_base_dir, f'node{node_idx}')
    node_dir.mkdir(parents=True, exist_ok=True)
    try:
        sftp_get(client, f'{build_dir}/compute_server/compute_server_{node_idx}.out',
                 str(node_dir / 'compute.out'))
    except OSError:
        logging.warning('Missing runtime log: node%s/compute.out', node_idx)


def verify_pps_sample(path, home, lane, catalog):
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.reader(stream, delimiter='\t')
        columns = ['home', 'lane', 'index', 'product'] + [f'part{i}' for i in range(len(catalog[0]))]
        if next(reader, None) != columns:
            raise RuntimeError(f'Invalid PPS sample header in {path}')
        rows = list(reader)
    if len(rows) != 32:
        raise RuntimeError(f'Expected 32 PPS orders in {path}')
    for index, row in enumerate(rows):
        try:
            node, worker, pos, product, *parts = map(int, row)
        except ValueError as error:
            raise RuntimeError(f'Invalid PPS sample in {path} at index {index}') from error
        if ((node, worker, pos) != (home, lane, index) or not 0 <= product < len(catalog)
                or product % 3 != home or parts != catalog[product]):
            raise RuntimeError(f'PPS order disagrees with planned catalog or origin in {path} at index {index}')


def fetch_node_results(client, node_idx, result_base_dir, build_dir, header=None):
    node_dir = os.path.join(result_base_dir, f"node{node_idx}")
    os.makedirs(node_dir, exist_ok=True)
    rp1 = f"{build_dir}/compute_server/result.txt"
    lp1 = os.path.join(node_dir, "result.txt")
    try:
        # 把远程的 result.txt 上传到本地来
        sftp_get(client, rp1, lp1)
    except Exception as e:
        raise FileNotFoundError(f"fetch node{node_idx} result failed: {rp1}") from e

    if os.getenv("HYBRID_TRACE_YES") == "1":
        for name in ("yes_participants.bin", "yes_replies.bin"):
            sftp_get(client, f"{build_dir}/compute_server/{name}", os.path.join(node_dir, name))
    if 'stats_page_hold_completed_count' in read_kv(lp1):
        sftp_get(client, f"{build_dir}/compute_server/page_hold.tsv",
                 os.path.join(node_dir, 'page_hold.tsv'))

    # Read back configuration AFTER CLI overrides; never save SSH credentials.
    sftp = client.open_sftp()
    try:
        effective = {}
        bench = base_workload(header['bench_name'])
        for name in ('compute_node_config.json', f"{bench}_config.json"):
            with sftp.open(f"{remote_workspace}/config/{name}") as source:
                effective[name] = redact(json.loads(source.read()))
        Path(node_dir, 'effective_config.json').write_text(json.dumps(effective, indent=2) + '\n')
        if header['bench_name'] == PPS_WORKLOAD:
            ycsb = effective['ycsb_config.json']['ycsb']
            expected = {k: header.get(k) for k in PPS_FIELDS}
            expected.update(num_record=PPS_PARTS + header['pps_products'], use_zipfian=0,
                            write_owner_count=0, id_reuse_prob=0, read_percent=0, write_percent=100)
            catalog = ycsb.get('pps_catalog')
            if (any(ycsb.get(k) != value for k, value in expected.items())
                    or ycsb.get('point_updates') != header.get('point_updates')
                    or fingerprint(catalog) != header['pps_catalog_sha256']):
                raise RuntimeError(f"node{node_idx} PPS configuration differs from the plan")
            for lane in range(header['thread_num']):
                name = f'pps_sample_{lane}.tsv'
                sample = Path(node_dir, name)
                sftp.get(f'{build_dir}/compute_server/{name}', str(sample))
                verify_pps_sample(sample, node_idx, lane, catalog)
        if header['bench_name'] == PAYMENT_WORKLOAD:
            bank = effective['smallbank_config.json']['smallbank']
            if (bank.get('payment_only'), bank['use_zipfian'], bank['zipf_theta']) != (1, 1, header['zipf_theta']):
                raise RuntimeError(f"node{node_idx} SmallBank payment configuration differs from the plan")
            for lane in range(header['thread_num']):
                name = f'smallbank_payment_sample_{lane}.tsv'
                sftp.get(f'{build_dir}/compute_server/{name}', str(Path(node_dir, name)))
        if header['bench_name'] == TENANT_WORKLOAD:
            ycsb = effective['ycsb_config.json']['ycsb']
            expected = {k: header.get(k) for k in TENANT_FIELDS}
            expected.update(num_record=TENANT_ROWS, use_zipfian=1, zipf_theta=header['zipf_theta'],
                            write_percent=round(header['write_txn_ratio'] * 100))
            if (any(ycsb.get(k) != value for k, value in expected.items())
                    or ('tenant_write_local_percent' in ycsb and type(ycsb['tenant_write_local_percent']) is not int)):
                raise RuntimeError(f"node{node_idx} YCSB tenant configuration differs from the plan")
            for lane in range(header['thread_num']):
                name = f'ycsb_tenant_sample_{lane}.tsv'
                sftp.get(f'{build_dir}/compute_server/{name}', str(Path(node_dir, name)))
        for key in ANCHOR_FIELDS:
            if header.get(key) is not None:
                actual = effective['compute_node_config.json']['local_compute_node'].get(key)
                if actual != header[key]:
                    raise RuntimeError(f"node{node_idx} {key}={actual!r}, expected {header[key]}")
        if header.get('id_reuse_prob') is not None:
            workload = effective[f'{bench}_config.json'][bench]
            actual = workload.get('id_reuse_prob')
            if actual != header['id_reuse_prob']:
                raise RuntimeError(f"node{node_idx} id_reuse_prob={actual!r}, expected {header['id_reuse_prob']}")
            actual_window = workload.get('id_reuse_window_size')
            if actual_window != header['id_reuse_window_size']:
                raise RuntimeError(f"node{node_idx} id_reuse_window_size={actual_window!r}, "
                                   f"expected {header['id_reuse_window_size']}")
    finally:
        sftp.close()


@contextmanager
def monitor_storage_io(result_dir, build_dir):
    # Stream counters into the result folder without a remote temporary file.
    # stdin EOF also stops the remote sampler if the runner disconnects.
    sampler = r"""
import os, sys, json, time, select
from pathlib import Path
from datetime import datetime
dev = os.stat(sys.argv[1]).st_dev
path = Path('/sys/dev/block/%s:%s' % (os.major(dev), os.minor(dev))).resolve()
if (path / 'partition').exists():
    path = path.parent
if list((path / 'slaves').iterdir()):
    raise RuntimeError('IOPS sampling requires a single backing block device')
boot = (Path(sys.argv[1]) / 'storage_boot.log').open(errors='replace')
# Select this run's storage process even when multiple runtime directories exist.
storage_dir = Path(sys.argv[1]).resolve()
storage_proc = None
for proc in Path('/proc').glob('[0-9]*'):
    try:
        if (proc / 'comm').read_text().strip() == 'storage_pool' and (proc / 'cwd').resolve() == storage_dir:
            storage_proc = proc
            break
    except OSError:
        continue
hz = os.sysconf('SC_CLK_TCK')
def cpu_sample():
    with Path('/proc/stat').open() as stat_file:
        ticks = list(map(int, stat_file.readline().split()[1:9]))
    sample = dict(host_ticks=sum(ticks), busy_ticks=sum(ticks[:3]) + sum(ticks[5:7]),
                  steal_ticks=ticks[7], logical_cpus=os.cpu_count())
    if storage_proc:
        try:
            fields = (storage_proc / 'stat').read_text().rsplit(')', 1)[1].split()
            sample.update(storage_start=fields[19], storage_pid=int(storage_proc.name),
                          storage_cpu_s=(int(fields[11]) + int(fields[12])) / hz)
        except FileNotFoundError:
            pass  # Storage may already have exited during drain.
    return sample

pending = ''
def forward_drain():
    global pending
    lines = (pending + boot.read()).split('\n')
    pending = lines.pop()
    for line in lines:
        if line.startswith('[WAL drain]'):
            print(line, flush=True)

while True:
    forward_drain()
    values = [int(v) for v in (path / 'stat').read_text().split()]
    print(json.dumps(dict(device=path.name, time=datetime.now().isoformat(sep=' '),
        monotonic_s=time.monotonic(), reads=values[0], writes=values[4],
        read_bytes=values[2] * 512, write_bytes=values[6] * 512, **cpu_sample())), flush=True)
    if select.select([sys.stdin], [], [], 1)[0]:
        forward_drain()
        break
"""
    output = Path(result_dir, 'storage', 'disk_io.jsonl')
    output.parent.mkdir(exist_ok=True)
    client = ssh_client(remote_server_host, remote_server_port, remote_server_user, remote_server_passwd)
    try:
        command = 'python3 -u -c ' + shlex.quote(sampler) + ' ' + shlex.quote(build_dir + '/storage_server')
        stdin, stdout, stderr = client.exec_command(command)
        def collect():
            with output.open('w') as target:
                for line in stdout:
                    if line.startswith('[WAL drain]'):
                        logging.info('%s', line.rstrip())
                    else:
                        target.write(line)
        collector = threading.Thread(target=collect)
        collector.start()
        try:
            yield
        finally:
            stdin.channel.shutdown_write()
            collector.join()
            if stdout.channel.recv_exit_status() != 0:
                logging.warning('Storage IOPS unavailable: %s', stderr.read().decode().strip())
    finally:
        client.close()


def fetch_storage_stats(result_base_dir, build_dir):
    out_dir = Path(result_base_dir, 'storage')
    out_dir.mkdir(exist_ok=True)
    client = ssh_client(remote_server_host, remote_server_port, remote_server_user, remote_server_passwd)
    try:
        try:
            sftp_get(client, f"{build_dir}/storage_server/storage_timing_stats.txt",
                     str(out_dir / 'storage_timing_stats.txt'))
        except (OSError, IOError):
            logging.warning('No fresh storage stats; stats.log will show N/A')
    finally:
        client.close()
    
def update_hot_rate(client, bench_name, hot_rate):
    if bench_name == "smallbank":
        cfg_name = "smallbank_config.json"
        section = "smallbank"
        key = "num_hot_rate"
    elif bench_name == "ycsb":
        cfg_name = "ycsb_config.json"
        section = "ycsb"
        key = "TX_HOT"
    else:
        return
        
    remote_cfg = os.path.join(remote_workspace, 'config', cfg_name)
    sftp = client.open_sftp()
    
    try:
        rf = sftp.open(remote_cfg, 'r')
        content = rf.read().decode('utf-8')
        rf.close()
    except Exception:
        sftp.close()
        return
        
    data = json.loads(content)
    if section in data:
        data[section][key] = int(hot_rate)
    
    tmp_remote = os.path.join(remote_workspace, 'config', f'.{cfg_name}.tmp')
    wf = sftp.open(tmp_remote, 'w')
    wf.write(json.dumps(data, indent=2))
    wf.flush()
    wf.close()
    sftp.close()
    ssh_exec(client, [f"mv {tmp_remote} {remote_cfg}"], verbose=False)

def read_node_matrix_kv(path):
    """
    Reads result file and returns a dictionary of {key: value} and a list of keys in order.
    Also returns a list of values for backward compatibility if needed, but we prefer KV.
    """
    if not os.path.exists(path):
        return {}, []
    
    data = {}
    keys_order = []
    
    with open(path, 'r', encoding='utf-8') as f:
        for line_idx, line in enumerate(f):
            line = line.strip()
            if not line: continue
            
            key = None
            val = None
            
            # Handle key=value format
            if '=' in line:
                parts = line.split('=')
                if len(parts) == 2:
                    key = parts[0].strip()
                    val_str = parts[1].strip()
                    try:
                        # Handle multiple values if present (though usually one)
                        sub_parts = val_str.split()
                        if len(sub_parts) == 1:
                            val = float(sub_parts[0])
                        else:
                            val = [float(x) for x in sub_parts]
                    except Exception:
                        pass
            else:
                # Handle raw value format (fallback using line index as implicit key if needed, or just "line_N")
                # But for aggregation, we need alignment. 
                # If we mix raw and kv, it's messy.
                # Let's assume if it's raw numbers, we treat them as sequential values
                try:
                    parts = line.split()
                    if len(parts) == 1:
                        val = float(parts[0])
                    else:
                        val = [float(x) for x in parts]
                    # Generate a key based on line number for alignment if no key
                    key = f"line_{line_idx+1}" 
                except Exception:
                    pass
            
            if key and val is not None:
                data[key] = val
                keys_order.append(key)
                
    return data, keys_order

def aggregate_results(result_base_dir, node_count):
    # Mapping of known keys that should be SUMMED
    # All other keys will be AVERAGED by default
    known_sum_keys = {
        'throughput', 
        'fetch_from_remote_count',
        'fetch_from_storage_count',
        'fetch_from_local_count',
        'evicted_pages_count',
        'wait_log_flush_count', 'ownership_transfer_count', 'ownership_transfer_time_total',
        'notify_push_page_count', 'notify_push_page_time',
        'wait_log_flush_time', 'wait_log_flush_push_page_time', 'wait_log_flush_evict_page_time', 'wait_log_flush_tx_over_time',
        'log_flush_count', 'log_flush_time', 'log_flush_total_batch',

        'commit_log_count', 'prepare_log_count', 'backup_log_count',
        'update_log_count',
        'lazy_getpage_dire', 'lazy_getpage_wait', 'lazy_2RTT_count', 'lazy_3RTT_count',
        'tx_begin_time', 'tx_exe_time', 'tx_fetch_exe_time', 'tx_commit_time', 'tx_abort_time', 'TxWaitAbortLogTime',
        'wait_commit_log_time', 'wait_prepare_log_time', 'wait_backup_log_time',
        'tx_write_commit_log_time', 'tx_write_commit_log_time2',
        'tx_write_prepare_log_time', 'tx_write_backup_log_time',
        'tx_get_timestamp_time1', 'tx_get_timestamp_time2',
        'twopc_remote_fetch_time', 'twopc_remote_fetch_count', 'fetch_storage_page_time',
        'single_txn_count', 'distribute_txn_count',
        'hybrid_2pc_commit_count', 'hybrid_lazy_commit_count'
    }
    
    for name in MVCC_COMPUTE_TIMINGS:
        known_sum_keys.add(name + '_ns')
        known_sum_keys.add(MVCC_COUNT_KEYS.get(name, name + '_count'))

    # We will collect all data into a structure: {key: [val_node0, val_node1, ...]}
    aggregated_data = {}
    all_keys_order = [] # To preserve output order from the first node
    
    for i in range(node_count):
        p = os.path.join(result_base_dir, f"node{i}", "result.txt")
        node_data, node_keys = read_node_matrix_kv(p)
        
        if i == 0:
            all_keys_order = node_keys
            
        for k, v in node_data.items():
            if k not in aggregated_data:
                aggregated_data[k] = []
            aggregated_data[k].append(v)
            
    if not aggregated_data:
        return [], []

    # Now aggregate
    final_rows = []
    final_keys = []
    
    # Use the order from the first node (or collected keys)
    # If some nodes miss keys, they will just contribute fewer values (we can handle len < node_count)
    
    for k in all_keys_order:
        vals = aggregated_data.get(k, [])
        if not vals:
            continue
            
        # Check if values are lists (like per-type try/commit counts)
        is_list_val = isinstance(vals[0], list)
        
        if is_list_val:
            # For lists (like [try, commit]), we usually SUM them element-wise
            val_len = len(vals[0])
            summed_list = [0.0] * val_len
            
            for v_list in vals:
                if isinstance(v_list, list) and len(v_list) == val_len:
                    for idx, v in enumerate(v_list):
                        summed_list[idx] += v
            
            final_rows.append(summed_list)
            final_keys.append(k)
            
        else:
            # Single value
            # Decide SUM or AVG
            # Check partial match for keys ending with known sum keys (e.g. "something_throughput")
            # or just exact match. Given we control run.cc, exact match is preferred, 
            # but legacy keys might need care.
            should_sum = False
            if k in known_sum_keys:
                should_sum = True
            elif k.startswith('line_'):
                # Legacy line_X keys: check our hardcoded map
                # But wait, we moved away from line_X in run.cc
                # This is only for reading OLD result files.
                # If reading old files, keys are line_2, line_4 etc.
                if k in {'line_2', 'line_4', 'line_5', 'line_6', 'line_7'}:
                    should_sum = True
            
            if should_sum:
                val = sum(vals)
            else:
                val = sum(vals) / len(vals)
            final_rows.append([val])
            final_keys.append(k)

    return final_rows, final_keys

def require_mvcc_statistics(raw, timings, source, extra=()):
    required = set(extra)
    for name in timings:
        required.add(MVCC_COUNT_KEYS.get(name, name + '_count'))
        required.add(MVCC_NS_KEYS.get(name, name + '_ns'))
    missing = sorted(required.difference(raw))
    if missing:
        raise RuntimeError(f'Missing MVCC statistics in {source}: {", ".join(missing)}')


def write_case_stats(directory, metadata):
    def show_mvcc_timing(timing, per_attempt):
        with (Path(directory) / 'summary_human.txt').open('a', encoding='utf-8') as summary:
            for key, value in per_attempt.items():
                summary.write(f"{key}={value if value is not None else 'N/A'}\n")

    return write_stats(directory, metadata, on_mvcc_timing=show_mvcc_timing)


def write_summary(result_base_dir, summary_tuple, header=None):
    # summary_tuple is (rows, keys)
    if isinstance(summary_tuple, list):
        # Backward compatibility if someone passes just rows
        summary = summary_tuple
        keys = []
    else:
        summary, keys = summary_tuple

    p = os.path.join(result_base_dir, "result.txt")
    with open(p, 'w', encoding='utf-8') as f:
        if header:
            for k, v in header.items():
                f.write(f"{k}={v}\n")
        
        for i, row in enumerate(summary):
            val_str = " ".join(str(x) for x in row)
            if i < len(keys) and keys[i] and not keys[i].startswith('line_'):
                f.write(f"{keys[i]}={val_str}\n")
            else:
                f.write(f"{val_str}\n")


def write_header_to_path(file_path, header):
    if not os.path.exists(file_path):
        return
    with open(file_path, 'r', encoding='utf-8') as fr:
        content = fr.read()
    with open(file_path, 'w', encoding='utf-8') as fw:
        for k, v in header.items():
            fw.write(f"{k}={v}\n")
        fw.write(content)

def fetch_collection_results(combo_dir, build_dir, mode):
    """Fetch the result produced autonomously by meta server."""
    client = ssh_client(remote_server_host, remote_server_port, remote_server_user, remote_server_passwd)
    try:
        with client.open_sftp() as sftp:
            with sftp.open(f'{build_dir}/remote_server/page_cost_files.txt', 'rb') as manifest:
                for source in manifest.read().decode().splitlines():
                    if source.startswith('ERROR\t'):
                        raise RuntimeError(source)
                    target = Path(combo_dir, Path(source).name)
                    pending = target.with_suffix('.tsv.tmp')
                    sftp.get(source, str(pending))
                    pending.replace(target)
            if mode != 'hybrid':
                return
            with sftp.open(f'{build_dir}/remote_server/hybrid_reply.json') as source:
                reply = json.load(source)
            atomic_json(Path(combo_dir, 'hybrid_reply.json'), reply)
            if reply.get('directory'):
                def download(remote, local):
                    local.mkdir(parents=True, exist_ok=True)
                    for entry in sftp.listdir_attr(remote):
                        source = remote + '/' + entry.filename
                        target = local / entry.filename
                        if stat.S_ISDIR(entry.st_mode):
                            download(source, target)
                        elif stat.S_ISREG(entry.st_mode):
                            if re.fullmatch(r'page_cost_[0-9]+_[a-z]+\.tsv', entry.filename):
                                # The case root already contains this window. Preserve the old reader path.
                                (local / 'page_costs.tsv').symlink_to(os.path.relpath(
                                    Path(combo_dir, entry.filename), local))
                            elif entry.filename in ('cost_model_access.tsv', 'cost_model_commit.tsv'):
                                sftp.get(source, str(Path(combo_dir, entry.filename)))
                            else:
                                sftp.get(source, str(target))
                download(reply['directory'], Path(combo_dir, 'hybrid'))
        if not reply.get('complete'):
            raise RuntimeError('Hybrid optimization failed: ' + reply.get('error', 'incomplete'))
        logging.info('Hybrid selected %s pages; phase results: %s/hybrid/phases.tsv',
                     reply.get('selected_pages', 0), combo_dir)
    finally:
        client.close()


def compute_args(case, mode, node):
    execution_mode = ('mix' if mode == 'hybrid' else
                      '2pc' if mode in ('2pc-cornus', '2pc-cornus-opt') else mode)
    args = [base_workload(case['workload']), execution_mode, case['threads'], case['write_txn_ratio']]
    if case['workload'] not in AFFINITY_WORKLOADS:
        args.append(case['local_ratio'])
    args.append(node)
    return ' '.join(map(str, args))


def run_case_mode(result_dir, case, mode, settings, run_fingerprint, wal_batch_trace=None):
    bench_name = case['workload']
    dataset = base_workload(bench_name)
    pattern_settings = {k: case[k] for k in ('affinity_txn_ratio', 'friend_seed', *ANCHOR_FIELDS, *CHAT_FIELDS,
                                            *TENANT_FIELDS, *PPS_FIELDS)
                        if case.get(k) is not None}
    if bench_name == PPS_WORKLOAD:
        ycsb = settings['config']['ycsb_config.json']['ycsb']
        catalog = ycsb['pps_catalog']
        pattern_settings['pps_catalog_sha256'] = fingerprint(catalog[:case['pps_products']])
        if 'point_updates' in ycsb:
            pattern_settings['point_updates'] = ycsb['point_updates']
    if case['access_pattern'] == 'handoff':
        pattern_settings.update({k: v for k, v in settings['config']['ycsb_config.json']['ycsb'].items()
                                 if k.startswith('handoff_')})
    reuse_prob = case.get('id_reuse_prob')
    reuse_window = case.get('id_reuse_window_size')
    if bench_name in ID_REUSE_WORKLOADS:
        # Older plans inherited each missing field from the saved workload configuration.
        config = settings['config'][f'{dataset}_config.json'][dataset]
        reuse_prob = case.get('id_reuse_prob', config.get('id_reuse_prob', 0.0))
        reuse_window = case.get('id_reuse_window_size', config.get('id_reuse_window_size', 64))
    current_attempt_num = case['attempts']
    thread_num = case['threads']
    locality = {} if case['local_ratio'] is None else {'local_ratio': case['local_ratio']}
    if bench_name not in AFFINITY_WORKLOADS:
        locality['local_txn_ratio'] = case['local_ratio']
    use_zipfian = case['access_pattern'] == 'theta'
    pattern_value = case['pattern_value']
    write_txn_ratio = case['write_txn_ratio']
    hybrid_skew_threshold = case['hybrid_skew_threshold']
    hot_key_top_n = case['hot_key_top_n']
    combo_dir_name = case['directory']
    combo_dir = str(plan.result_path(result_dir, case, mode))
    configs = settings['config']
    train_only = False
    rules = None
    if mode == 'hybrid':
        options = configs['compute_node_config.json']['hybrid_pipeline']
        train_only = options.get('train_only', False)
        if hybrid_rules.RULE_FILE in configs:
            saved = configs[hybrid_rules.RULE_FILE][str(case['case_id'])]
            rules = hybrid_rules.validate(saved, hybrid_context(configs, case))
        else:
            check_hybrid_duration(case, options)
    build_dir = remote_build_dir
    logging.info(f"Set Account Success for {bench_name}")
    distribute_case_configs(configs, case, mode)
    logging.info("Case configuration installed on all nodes")

    # 重新连接 rs_client 用于启动服务
    try:
        rs_client = ssh_client(remote_server_host, remote_server_port , remote_server_user, remote_server_passwd)
    except Exception:
        logging.error("SSH connect failed when starting remote services; aborting this run.")
        raise
    # 启动 remote_server 和 storage_server
    final_replay = settings.get('storage_final_replay', 'drain')
    prewarm_replay = settings.get('storage_prewarm_replay', 'drain')
    ok = start_remote_services_checked(rs_client, remote_build_dir, dataset,
                                       wal_batch_trace=wal_batch_trace, final_replay=final_replay, prewarm_replay=prewarm_replay,
                                       reuse_wal_files=settings.get('reuse_wal_files', False))
    logging.info("Start Remote Over")
    rs_client.close()
    if not ok:
        logging.error("remote services failed to start; check build_dir paths and binaries")
        raise RuntimeError('remote services failed to start')

    os.makedirs(combo_dir, exist_ok=True)

    logging.info(f"Creating Dir , {combo_dir}")
    threads = []
    thread_errors = []
    thread_error_lock = threading.Lock()
    cancel_event = threading.Event()
    def run_node(i, host, port, out_dir):
        try:
            client = ssh_client(host, port, compute_server_usernames[i], compute_server_passwords[i])
            try:
                ensure_compute_killed(client)
                remove_remote_compute_outputs(client, build_dir)
                args = compute_args(case, mode, i)
                log_path = f"{build_dir}/compute_server/compute_server_{i}.out"
                logging.info(f"Starting ComputeServer , hostname = {host} , args = {args}")
                node_dir = Path(out_dir, f'node{i}')
                node_dir.mkdir(parents=True, exist_ok=True)
                try:
                    with (node_dir / 'compute.out').open('w') as compute_output:
                        exit_code, _, err = start_compute_blocking(client, build_dir, args, log_path, compute_output, cancel_event=cancel_event)
                finally:
                    fetch_runtime_logs(client, i, out_dir, build_dir)
                if exit_code != 0:
                    raise RuntimeError(f"compute_server exited with code {exit_code}, detail={err[-1200:]}")
                logging.info("Running ComputeServer Over")
                header = {
                    "round": 0,  # Retained only in the legacy summary schema.
                    "case_id": case["case_id"],
                    "bench_name": bench_name,
                    **pattern_settings,
                    "system_name": mode,
                    **locality,
                    "use_zipfian": use_zipfian,
                    "zipf_theta": pattern_value if use_zipfian else "",
                    "id_reuse_prob": reuse_prob,
                    "id_reuse_window_size": reuse_window,
                    "tx_hot": pattern_value if case['access_pattern'] == 'txhot' else "",
                    "thread_num": thread_num,
                    "write_txn_ratio": write_txn_ratio,
                    "hybrid_skew_threshold": hybrid_skew_threshold,
                    "hot_key_top_n": hot_key_top_n,
                    "node_count": len(compute_server_hostnames),
                    "combo_path": out_dir
                }
                fetch_node_results(client, i, out_dir, build_dir, header)
                if bench_name in CHAT_WORKLOADS:
                    with client.open_sftp() as sftp:
                        names = [f'ycsb_chat_{kind}_{lane}.tsv' for kind in ('counts', 'sample')
                                 for lane in range(thread_num)]
                        if i == 0:
                            names.append('ycsb_chat_groups.tsv')
                        for name in names:
                            sftp.get(f'{build_dir}/compute_server/{name}', str(node_dir / name))
                if case['access_pattern'] == 'handoff':
                    with client.open_sftp() as sftp:
                        for lane in range(thread_num):
                            name = f'ycsb_handoff_{lane}.tsv'
                            sftp.get(f'{build_dir}/compute_server/{name}', str(node_dir / name))
            finally:
                client.close()
        except Exception as e:
            cancel_event.set()
            logging.error(f"node {i} failed for {combo_dir_name} mode={mode}: {e}")
            with thread_error_lock:
                thread_errors.append(f"node{i}:{e}")

    with monitor_storage_io(combo_dir, build_dir):
        # 让所有的计算节点，都去跑 computeserver
        for idx, host in enumerate(compute_server_hostnames):
            t = threading.Thread(target=run_node, args=(idx, host, compute_server_ports[idx], combo_dir))
            threads.append(t)
            t.start()

        try:
            for t in threads:
                while t.is_alive():
                    t.join(timeout=1)
                    check_case_space(build_dir, combo_dir)
                    if settings.get('reuse_wal_files'):
                        from tools.benchmark.aliyun_runtime import check_wal_writer
                        check_wal_writer(Path(build_dir) / 'storage_server')
        except BaseException:
            cancel_event.set()
            for t in threads:
                t.join()
            raise

    if thread_errors:
        raise RuntimeError(f"{combo_dir_name} mode={mode} failed: {'; '.join(thread_errors)}")

    if rules is None:
        fetch_collection_results(combo_dir, build_dir, mode)
    fetch_storage_stats(combo_dir, build_dir)
    storage_stats = read_kv(Path(combo_dir, 'storage', 'storage_timing_stats.txt'))
    if storage_stats.get('storage_prewarm_replay_policy') != prewarm_replay:
        raise RuntimeError(f'Storage did not confirm the planned {prewarm_replay} prewarm policy')
    if 'storage_final_replay' in settings and storage_stats.get('storage_final_replay_policy') != final_replay:
        raise RuntimeError(f'Storage did not confirm the planned {final_replay} shutdown in {combo_dir}')
    compute_config = settings['config']['compute_node_config.json']
    uses_mvcc = mode in ('lazy', '2pc', '2pc-cornus', '2pc-cornus-opt', 'mix', 'hybrid')
    protocols = set()
    for idx in range(len(compute_server_hostnames)):
        raw = read_kv(Path(combo_dir, f'node{idx}', 'result.txt'))
        reported = raw.get('mvcc_commit_protocol')
        protocols.add(reported)
        if uses_mvcc:
            if reported != 'remote_tso_tit':
                raise RuntimeError(f'node{idx} reports MVCC protocol {reported!r} in {combo_dir}')
            require_mvcc_statistics(raw, MVCC_COMPUTE_TIMINGS, f'{combo_dir}/node{idx}',
                                    extra=(key for key, _, _ in UNDO_ACTIVITY))
    if uses_mvcc:
        storage = Path(combo_dir, 'storage', 'storage_timing_stats.txt')
        require_mvcc_statistics(read_kv(storage), MVCC_STORAGE_TIMINGS, storage)
    if len(protocols) != 1:
        raise RuntimeError(f'Nodes report different MVCC protocols in {combo_dir}: {protocols}')
    protocol = protocols.pop()

    combo_header = {
        "round": 0,  # Retained only in the legacy summary schema.
        "case_id": case["case_id"],
        "bench_name": bench_name,
        **pattern_settings,
        "system_name": mode,
        **locality,
        "use_zipfian": use_zipfian,
        "zipf_theta": pattern_value if use_zipfian else "",
        "id_reuse_prob": reuse_prob,
        "id_reuse_window_size": reuse_window,
        "tx_hot": pattern_value if case['access_pattern'] == 'txhot' else "",
        "thread_num": thread_num,
        "write_txn_ratio": write_txn_ratio,
        "hybrid_skew_threshold": hybrid_skew_threshold,
        "hot_key_top_n": hot_key_top_n,
        "node_count": len(compute_server_hostnames),
        "combo_path": combo_dir
    }
    if train_only:
        rules = hybrid_rules.export(combo_dir, hybrid_context(configs, case))
    if rules is not None:
        combo_header.update(hybrid_stage='train' if train_only else 'replay',
                            rule_version=rules['version'], rules_sha256=rules['sha256'],
                            selected_pages=rules['selected_pages'], selected_keys=rules['selected_keys'],
                            training_seconds=rules['training_seconds'], search_seconds=rules['search_seconds'],
                            calibration_home=rules['calibration_home'])
    if train_only:
        # Training has a timeout, not a comparable TPS window. Preserve raw
        # diagnostics, but never publish the aggregate as a benchmark score.
        metadata = dict(combo_header, status='complete', case_fingerprint=fingerprint(case),
                        planned_case=case, run_fingerprint=run_fingerprint,
                        code_revision=settings['code_revision'], source_fingerprint=settings['source_fingerprint'])
        overview = dict(source=str(Path(combo_dir, hybrid_rules.RULE_FILE)), **combo_header)
        atomic_text(Path(combo_dir, 'stats.log'), ''.join(f'{k}={v}\n' for k, v in overview.items()))
        if not isolated_runtime:
            plan.atomic_json(Path(combo_dir, 'metadata.json'), metadata)
            cleanup_compute_logs_all_nodes(build_dir)
        return metadata, overview
    combo_summary, combo_keys = aggregate_results(combo_dir, len(compute_server_hostnames))
    # write dual outputs: human-friendly and machine-friendly
    mat_path = os.path.join(combo_dir, "summary_matrix.txt")
    with open(mat_path, 'w', encoding='utf-8') as mf:
        for row in combo_summary:
            mf.write(" ".join(str(x) for x in row) + "\n")
    # human
    human_path = os.path.join(combo_dir, "summary_human.txt")

    # Convert aggregated results to a dictionary for easier lookup
    summary_dict = {}
    for i, k in enumerate(combo_keys):
        summary_dict[k] = combo_summary[i]

    with open(human_path, 'w', encoding='utf-8') as hf:
        for k, v in combo_header.items():
            hf.write(f"{k}={v}\n")

        # Write all metrics from the dictionary directly, or filter/order if needed
        # The previous logic had hardcoded order. Let's try to preserve it but use keys.

        # Standard metrics
        std_keys = [
            'total_time_seconds', 'throughput', 'lock_ratio',
            'fetch_from_remote_count', 'fetch_from_storage_count', 'fetch_from_local_count',
            'evicted_pages_count'
        ]

        for k in std_keys:
            # Fallback to index-based if key not found (legacy support)
            val = 0
            if k in summary_dict:
                val = summary_dict[k][0]
            else:
                # Try finding it in combo_keys with line_ prefix fallback?
                # Or just skip/zero.
                pass
            hf.write(f"{k}={val}\n")

        # Transaction Types
        if dataset == 'smallbank':
            types = ['Amalgamate','Balance','DepositChecking','SendPayment','TransactSaving','WriteCheck']
            type_names = ['Amalgamate','Balance','DepositChecking','SendPayment','TransactSaving','WriteCheck']
        elif dataset == 'ycsb':
            types = ['ycsb_tx']
            type_names = ['ycsb_tx0']
        elif dataset == 'tatp':
            type_names = ['GetSubscriberData', 'GetNewDestination', 'GetAccessData', 'UpdateSubscriberData',
                          'UpdateLocation', 'InsertCallForwarding', 'DeleteCallForwarding']
        elif dataset == 'sysbench':
            type_names = ['ReadOnly', 'ReadWrite']
        elif dataset == 'tpcc':
            types = ['NewOrder','Payment','OrderStatus','Delivery','StockLevel']
            type_names = ['NewOrder','Payment','OrderStatus','Delivery','StockLevel']
        else:
            types = []
            type_names = []

        for t in type_names:
            key_try_commit = f"{t}_try_commit"
            if key_try_commit in summary_dict:
                vals = summary_dict[key_try_commit]
                if len(vals) >= 2:
                    hf.write(f"{t}_try={vals[0]}\n")
                    hf.write(f"{t}_commit={vals[1]}\n")
            else:
                hf.write(f"{t}_try=0\n")
                hf.write(f"{t}_commit=0\n")

        for t in type_names:
            key_rr = f"{t}_rollback_rate"
            val = 0
            if key_rr in summary_dict:
                val = summary_dict[key_rr][0]
            hf.write(f"{t}_rollback_rate={val}\n")

        # Stages
        stages = [
            'tx_begin_time','tx_exe_time','wait_log_flush_time',
            'wait_log_flush_push_page_time','wait_log_flush_evict_page_time','wait_log_flush_tx_over_time',
            'wait_commit_log_time','wait_prepare_log_time','wait_backup_log_time',
            'wait_log_flush_count','ownership_transfer_count','ownership_transfer_time_total','notify_push_page_count','notify_push_page_time','log_flush_count','log_flush_time','log_flush_avg_batch',
            'log_flush_max_batch','log_flush_total_batch',
            'tx_commit_time','tx_abort_time','TxWaitAbortLogTime',
            'fetch_storage_page_time',
            'tx_fetch_exe_time',
            'tx_commit_fetch_page_time',

            'commit_log_count','prepare_log_count','backup_log_count',
            'tx_get_timestamp_time1','tx_get_timestamp_time2',
            'tx_write_commit_log_time', 'tx_write_commit_log_time2',
            'tx_write_prepare_log_time', 'tx_write_backup_log_time',
            'update_log_count',
            'single_txn_count', 'distribute_txn_count',
            'hybrid_2pc_commit_count', 'hybrid_lazy_commit_count',
            'ownership_transfer_time_avg_ms',
            'twopc_remote_fetch_time', 'twopc_remote_fetch_count'
        ]

        for k in stages:
            val = 0
            if k in summary_dict:
                val = summary_dict[k][0]
            hf.write(f"{k}={val}\n")

    local_config = compute_config['local_compute_node']
    metadata = dict(combo_header, status='complete', mvcc_commit_protocol=protocol, case_name=combo_dir_name,
                    storage_final_replay=final_replay, storage_prewarm_replay=prewarm_replay,
                    case_fingerprint=fingerprint(case), planned_case=case,
                    run_mode=case['run_mode'], run_seconds=case['run_seconds'], prewarm_seconds=case['prewarm_seconds'],
                    attempts_per_thread=current_attempt_num,
                    generate_log=local_config.get('generate_log', 1),
                    parallel_page_fetch=local_config.get('parallel_page_fetch', 0),
                    wal_transport='stream' if compute_config.get('wal_stream', False) else 'sync_rpc',
                    rpc_transport='rdma' if settings['config']['compute_node_config.json']['use_rdma'] else 'tcp',
                    run_fingerprint=run_fingerprint,
                    code_revision=settings['code_revision'],
                    source_fingerprint=settings['source_fingerprint'])
    overview = write_case_stats(combo_dir, metadata)
    if not isolated_runtime:
        plan.atomic_json(Path(combo_dir, 'metadata.json'), metadata)
        cleanup_compute_logs_all_nodes(build_dir)
    return metadata, overview


class BenchmarkPlan:
    MODES = ('eager', 'lazy', '2pc', '2pc-cornus', '2pc-cornus-opt', 'single', 'mix', 'hybrid')
    FIELDS = ('case_id', 'workload', 'threads', 'nodes', 'attempts', 'local_ratio', 'access_pattern', 'pattern_value', 'id_reuse_prob', 'id_reuse_window_size', 'affinity_txn_ratio', 'friend_seed', 'write_txn_ratio', 'hybrid_skew_threshold', 'hot_key_top_n', 'run_mode', 'run_seconds', 'prewarm_seconds', 'modes', 'directory')
    INT_FIELDS = ('case_id', 'threads', 'nodes', 'attempts', 'hot_key_top_n')
    FLOAT_FIELDS = ('pattern_value', 'write_txn_ratio', 'hybrid_skew_threshold', 'run_seconds', 'prewarm_seconds')
    atomic_text = staticmethod(atomic_text)
    atomic_json = staticmethod(atomic_json)

    @staticmethod
    def case_name(case):
        value = lambda key: format(case[key], 'g')
        name = f"case_{case['case_id']:03d}-{case['workload'].lower()}-t{case['threads']}-{case['access_pattern']}{value('pattern_value')}"
        if case['local_ratio'] is not None:
            name += f"-lr{value('local_ratio')}"
        name += f"-wr{value('write_txn_ratio')}-mix_thres{value('hybrid_skew_threshold')}-topn{case['hot_key_top_n']}"
        if case.get('id_reuse_prob') is not None:
            name += f"-reuse{value('id_reuse_prob')}"
            if 'id_reuse_window_size' in case:
                name += f"-win{case['id_reuse_window_size']}"
        if case.get('affinity_txn_ratio') is not None:
            name += f"-aff{value('affinity_txn_ratio')}-seed{case['friend_seed']}"
        if case.get('friend_anchor_reuse_prob') is not None:
            name += f"-anchor{value('friend_anchor_reuse_prob')}-win{case['friend_anchor_reuse_window_size']}"
        if case.get('chat_session_ms') is not None:
            name += f"-session{case['chat_session_ms']}ms-active{case['chat_active_users']}"
        if 'pps_seed' in case:
            if case.get('pps_items', PPS_PARTS_PER_PRODUCT) != PPS_PARTS_PER_PRODUCT or case.get('pps_external', -1) != -1:
                name += f"-items{case['pps_items']}-external{case['pps_external']}"
            name += f"-seed{case['pps_seed']}"
        if case.get('tenant_shared_percent') is not None:
            name += f"-shared{case['tenant_shared_percent']}-seed{case['tenant_seed']}"
            if 'tenant_write_pattern' in case:
                name += f"-writes-{case['tenant_write_pattern']}"
            if 'tenant_write_local_percent' in case:
                name += f"-localwrite{case['tenant_write_local_percent']}"
        return name

    @staticmethod
    def validate(cases, *, fields=None):
        if not cases:
            raise ValueError('Case plan is empty')
        if fields is None:
            fields = BenchmarkPlan.fields_for(cases[0])
        fields = set(fields)
        for (expected_id, case) in enumerate(cases, 1):
            if set(case) != fields or case['case_id'] != expected_id:
                raise ValueError('Case plan requires consecutive case IDs starting at 1 and the supported schema')
            if case['workload'] not in WORKLOADS:
                raise ValueError('Unsupported workload in case plan')
            if any((type(case[k]) is not int or case[k] < 1 for k in BenchmarkPlan.INT_FIELDS)):
                raise ValueError('Case IDs, threads, nodes, attempts and top-N must be positive integers')
            if case['run_mode'] not in ('count', 'time'):
                raise ValueError('run_mode must be count or time')
            if not (0 <= case['prewarm_seconds'] <= 86400):
                raise ValueError('Invalid benchmark prewarm time')
            if not (0 < case['run_seconds'] <= 86400):
                raise ValueError('Invalid benchmark run time')
            if any((not math.isfinite(case[k]) for k in BenchmarkPlan.FLOAT_FIELDS)):
                raise ValueError('Non-finite parameter in case plan')
            if case['local_ratio'] is None:
                if case['workload'] not in AFFINITY_WORKLOADS:
                    raise ValueError('Regular workloads require local_ratio')
            elif not 0 <= case['local_ratio'] <= 1:
                raise ValueError('local_ratio must be between 0 and 1')
            if any((not 0 <= case[k] <= 1 for k in ('write_txn_ratio', 'hybrid_skew_threshold'))):
                raise ValueError('Ratios must be between 0 and 1')
            if case['workload'] == PPS_WORKLOAD:
                products, seed = case.get('pps_products'), case.get('pps_seed')
                items = case.get('pps_items', PPS_PARTS_PER_PRODUCT)
                external = case.get('pps_external', -1)
                if (('pps_items' in case) != ('pps_external' in case) or type(items) is not int
                        or not 1 <= items <= 24 or type(external) is not int or not -1 <= external <= items):
                    raise ValueError('PPS requires 1..24 items and -1..items external parts')
                if (case['nodes'] != 3 or case['run_mode'] != 'time' or type(products) is not int
                        or products < 3 or products % 3 or type(seed) is not int or not 0 <= seed < 2**32
                        or case['local_ratio'] != 1 or case['write_txn_ratio'] != 1
                        or case['access_pattern'] != 'products' or case['pattern_value'] != products
                        or case.get('affinity_txn_ratio') is not None or case.get('friend_seed') is not None):
                    raise ValueError('PPS requires 3 nodes, time mode, equal product counts and local OrderProduct only')
            elif fields.intersection(PPS_FIELDS):
                raise ValueError('PPS settings require --workloads pps alone')
            elif case['access_pattern'] not in ('theta', 'txhot', 'handoff') or case['pattern_value'] < 0:
                raise ValueError('Invalid access pattern')
            if case['workload'] == PAYMENT_WORKLOAD and (
                    case['access_pattern'] != 'theta' or case['local_ratio'] != 1
                    or case['write_txn_ratio'] != 1 or case.get('id_reuse_prob') != 0):
                raise ValueError('SmallBank payment requires local payers, Zipf payees, only writes and no ID reuse')
            if case['workload'] == TENANT_WORKLOAD:
                shared, seed = (case.get(k) for k in TENANT_BASE_FIELDS)
                write_pattern = case.get('tenant_write_pattern', 'random')
                if write_pattern not in TENANT_WRITE_PATTERNS:
                    raise ValueError('Invalid tenant write pattern')
                if write_pattern != 'random' and case['write_txn_ratio'] != 0.7:
                    raise ValueError('YCSB tenant matched, single and split require 3 reads and 7 writes')
                if 'tenant_write_local_percent' in case:
                    local = case['tenant_write_local_percent']
                    if write_pattern != 'single' or type(local) is not int or not 0 <= local <= 100:
                        raise ValueError('--tenant-write-local-percent requires single and an integer in [0, 100]')
                if (type(shared) is not int or not 0 <= shared <= 100 or
                        type(seed) is not int or not 0 <= seed < 2**32 or
                        case['nodes'] != 3 or case['local_ratio'] != 1 - shared / 200 or
                        case['access_pattern'] != 'theta' or case['pattern_value'] >= 1 or
                        case['write_txn_ratio'] not in [i / 10 for i in range(11)] or
                        case.get('id_reuse_prob') != 0 or case.get('affinity_txn_ratio') is not None or
                        case.get('friend_seed') is not None):
                    raise ValueError('YCSB tenant requires 3 nodes, 0..100% shared, uint32 seed, matching locality, '
                                     '0 <= theta < 1, 0..10 writes out of 10 and no ID reuse or Friend')
            elif fields.intersection(TENANT_FIELDS):
                raise ValueError('Tenant settings require --workloads ycsb-tenant alone')
            if case['access_pattern'] == 'handoff' and (
                    case['workload'] != 'ycsb' or case['nodes'] != 3 or case['run_mode'] != 'time'
                    or case['pattern_value'] not in (0, 25, 50, 75, 100) or case.get('id_reuse_prob') != 0
                    or case['write_txn_ratio'] not in [i / 10 for i in range(1, 10)]):
                raise ValueError('YCSB handoff requires 3 nodes, time mode, no ID reuse and 1..9 writes out of 10')
            if case['workload'] in AFFINITY_WORKLOADS:
                if not 0 <= case['affinity_txn_ratio'] <= 1:
                    raise ValueError('affinity_txn_ratio must be between 0 and 1')
            if case['workload'] in CHAT_WORKLOADS:
                if (case['run_mode'] != 'time' or case['access_pattern'] != 'theta'
                        or case['local_ratio'] is None or case.get('friend_anchor_reuse_prob')
                        or case['write_txn_ratio'] not in [i / 10 for i in range(1, 10)]
                        or not 0 <= case['friend_seed'] < 2**32):
                    raise ValueError('Chat requires time mode, Zipf, locality, a uint32 seed, no anchor reuse and 1..9 writes')
                ms = case.get('chat_session_ms')
                if type(ms) is not int or not 1 <= ms < 2**32:
                    raise ValueError('Chat requires a positive uint32 session length in milliseconds')
                counts = [int(v) for v in (case.get('chat_active_users') or '').split('+')]
                if counts != sorted(set(counts)) or not all(1 <= k <= 10 for k in counts):
                    raise ValueError('Chat requires distinct active user counts between 1 and 10')
                if case['workload'] == STABLE_CHAT_WORKLOAD and not set(counts) <= {1, case['nodes']}:
                    raise ValueError('Stable chat requires 1 or the compute node count as active users')
            elif any(case.get(k) is not None for k in CHAT_FIELDS):
                raise ValueError('Chat settings require ycsb-friend-chat')
            if 'friend_anchor_reuse_prob' in fields:
                prob, size = (case[k] for k in ANCHOR_FIELDS)
                if case['workload'] in FRIEND_WORKLOADS:
                    if prob is None or not 0 <= prob <= 1 or type(size) is not int or size < 1:
                        raise ValueError('Invalid friend anchor reuse probability or window size')
                elif prob is not None or size is not None:
                    raise ValueError('Anchor reuse only applies to *-friend workloads')
            if 'id_reuse_prob' in fields:
                prob = case['id_reuse_prob']
                window = case.get('id_reuse_window_size')
                if case['workload'] in ID_REUSE_WORKLOADS:
                    if prob is None or not 0 <= prob <= 1:
                        raise ValueError('id_reuse_prob must be between 0 and 1')
                    if prob and case['access_pattern'] != 'theta':
                        raise ValueError('Positive id_reuse_prob requires Zipfian access')
                    if 'id_reuse_window_size' in fields and (type(window) is not int or window < 1):
                        raise ValueError('id_reuse_window_size must be a positive integer')
                elif prob is not None or window is not None:
                    raise ValueError('id_reuse_prob only applies to YCSB and SmallBank')
            if not case['modes'] or len(set(case['modes'])) != len(case['modes']) or any((m not in BenchmarkPlan.MODES for m in case['modes'])):
                raise ValueError('Invalid or duplicate mode in case plan')
            # 已保存的计划沿用旧目录名。
            suffix = f"-seconds{case['run_seconds']:g}" if case['run_mode'] == 'time' else f"-tx{case['attempts']}"
            directory = case['directory'].lower().removesuffix(suffix).replace('-skew', '-mix_thres')
            # 旧计划目录名带已删除的 -lockN 后缀。
            directory = re.sub(r'-lock[0-9]+$', '', directory)
            if directory != BenchmarkPlan.case_name(case):
                raise ValueError('Case directory does not match its ID and parameters')
        return cases

    @staticmethod
    def fields_for(case):
        # Preserve the original plan schema and fingerprint when reuse is disabled.
        return (BenchmarkPlan.FIELDS + (ANCHOR_FIELDS if 'friend_anchor_reuse_prob' in case else ())
                + (CHAT_FIELDS if 'chat_session_ms' in case else ())
                + tuple(k for k in (*TENANT_FIELDS, *PPS_FIELDS) if k in case))

    @staticmethod
    def generate(settings, node_count):
        cases = []
        pattern = 'theta' if settings['use_zipfian'] else 'txhot'
        values = settings['zipfian_theta'] if settings['use_zipfian'] else settings['tx_hot_list']
        handoff = settings.get('config', {}).get('ycsb_config.json', {}).get('ycsb', {}).get('handoff_shared_percent')
        if PPS_WORKLOAD in settings['bench_names']:
            if settings['bench_names'] != [PPS_WORKLOAD]:
                raise ValueError('Select --workloads pps alone')
            pattern, values = 'products', settings['pps_products']
        if TENANT_WORKLOAD in settings['bench_names']:
            if settings['bench_names'] != [TENANT_WORKLOAD]:
                raise ValueError('Select --workloads ycsb-tenant alone')
            tenant = settings['config']['ycsb_config.json']['ycsb']
            if tenant.get('write_owner_count') or 'chat_session_ms' in tenant:
                raise ValueError('YCSB tenant requires write_owner_count=0 and no Chat')
        use_chat = any(name in CHAT_WORKLOADS for name in settings['bench_names'])
        if use_chat:
            config = settings['config']['ycsb_config.json']['ycsb']
            if config.get('write_owner_count') or config['num_record'] < node_count * (node_count+1) * 10:
                raise ValueError('Chat requires write_owner_count=0 and enough records for one group per node')
        if handoff is not None:
            if settings['bench_names'] != ['ycsb']:
                raise ValueError('YCSB handoff requires --workloads ycsb')
            pattern, values = 'handoff', [handoff]
        requested = settings.get('id_reuse_probs')
        anchors = list(dict.fromkeys(float(p) for p in settings.get('friend_anchor_reuse_probs', [0.0])))
        capacity = settings.get('friend_anchor_reuse_window_size', 64)
        if not anchors or any(not 0 <= p <= 1 for p in anchors):
            raise ValueError('friend_anchor_reuse_probs must contain probabilities between 0 and 1')
        if type(capacity) is not int or capacity < 1:
            raise ValueError('friend_anchor_reuse_window_size must be a positive integer')
        use_anchors = any(anchors)
        if use_anchors and not set(FRIEND_WORKLOADS).intersection(settings['bench_names']):
            raise ValueError('Anchor reuse only applies to *-friend workloads')
        # Plans saved before the Friend locality sweep sampled globally.
        local = settings.get('friend_local_ratios')
        friend_localities = [None] if local is None else list(dict.fromkeys(local))
        if not friend_localities or any(p is not None and not 0 <= p <= 1 for p in friend_localities):
            raise ValueError('friend_local_ratios must contain probabilities between 0 and 1')
        if ('ycsb-friend' in settings['bench_names'] and (use_anchors or local is not None)
                and settings['config']['ycsb_config.json']['ycsb'].get('write_owner_count')):
            raise ValueError('Friend locality and anchor reuse require YCSB write_owner_count=0')
        window_setting = settings.get('id_reuse_window_size')
        if window_setting is not None and (type(window_setting) is not int or window_setting < 1):
            raise ValueError('id_reuse_window_size must be a positive integer')
        if requested is not None:
            if not requested or any(not 0 <= prob <= 1 for prob in requested):
                raise ValueError('id_reuse_probs must contain probabilities between 0 and 1')
            if any(requested) and not set(ID_REUSE_WORKLOADS + FRIEND_WORKLOADS).intersection(settings['bench_names']):
                raise ValueError('id_reuse_prob only applies to YCSB and SmallBank')
        for bench in settings['bench_names']:
            friend = bench in AFFINITY_WORKLOADS
            localities = friend_localities if friend else settings['local_ratios']
            write_ratios = settings['write_txn_ratios']
            ratios = settings.get('affinity_txn_ratios', affinity_txn_ratios) if friend else [None]
            patterns = settings.get('friend_zipfian_theta', friend_zipfian_theta) if friend and settings['use_zipfian'] else values
            probs = [None]
            window = None
            if bench in ID_REUSE_WORKLOADS:
                dataset = base_workload(bench)
                config = settings['config'][f'{dataset}_config.json'][dataset]
                values_for_bench = requested if requested is not None else [config.get('id_reuse_prob', 0.0)]
                probs = list(dict.fromkeys(float(prob) for prob in values_for_bench))
                window = int(window_setting) if window_setting is not None \
                    else int(config.get('id_reuse_window_size', 64))
                if window < 1:
                    raise ValueError(f'{bench} requires a positive id_reuse_window_size for ID reuse')
                if bench == PAYMENT_WORKLOAD:
                    if config['num_accounts'] < max(2, node_count):
                        raise ValueError('SmallBank payment needs at least two accounts and one per node')
                    # Collapse the sweep before taking the product. Other workloads retain their own axes.
                    localities, write_ratios, probs = [1.0], [1.0], [0.0]
                    patterns = list(dict.fromkeys(settings['zipfian_theta']))
            for value, local, writes, skew, topn, prob, ratio, anchor in itertools.product(
                    patterns, localities, write_ratios,
                    settings['hybrid_skew_thresholds'], settings['hot_key_top_ns'], probs, ratios,
                    anchors if friend else [None]):
                case = dict(case_id=len(cases) + 1, workload=bench, threads=settings['thread_num'],
                            nodes=node_count, attempts=settings['attempts'][base_workload(bench)],
                            local_ratio=None if local is None else float(local),
                            access_pattern='theta' if bench == PAYMENT_WORKLOAD else pattern,
                            pattern_value=float(value), id_reuse_prob=prob,
                            id_reuse_window_size=window, affinity_txn_ratio=ratio,
                            friend_seed=settings.get('friend_seed', friend_seed) if friend else None,
                            write_txn_ratio=float(writes), hybrid_skew_threshold=float(skew), hot_key_top_n=topn,
                            modes=list(settings['modes']), run_mode=settings['run_mode'],
                            run_seconds=float(settings['run_seconds']), prewarm_seconds=float(settings['prewarm_seconds']))
                if use_anchors:
                    case.update(friend_anchor_reuse_prob=anchor,
                                friend_anchor_reuse_window_size=capacity if friend else None)
                if bench == PPS_WORKLOAD:
                    pps = settings['config']['ycsb_config.json']['ycsb']
                    case.update({k: pps[k] for k in PPS_FIELDS if k in pps})
                    case['pps_products'] = value
                if bench == TENANT_WORKLOAD:
                    case.update({k: tenant[k] for k in TENANT_FIELDS if k in tenant})
                if use_chat:
                    chat = bench in CHAT_WORKLOADS
                    defaults = sorted({1, node_count}) if bench == STABLE_CHAT_WORKLOAD else [1, 3]
                    case.update(chat_session_ms=settings.get('chat_session_ms', 1000) if chat else None,
                                chat_active_users='+'.join(map(str, sorted(settings.get('chat_active_users', defaults))))
                                if chat else None)
                case['directory'] = BenchmarkPlan.case_name(case)
                cases.append(case)
        return BenchmarkPlan.validate(cases)

    @staticmethod
    def write_plan(root, cases):
        BenchmarkPlan.validate(cases)
        fields = BenchmarkPlan.fields_for(cases[0])
        out = io.StringIO()
        writer = csv.DictWriter(out, fieldnames=fields, delimiter='\t', lineterminator='\n')
        writer.writeheader()
        rows = [dict(c, modes=','.join(c['modes'])) for c in cases]
        writer.writerows(rows)
        BenchmarkPlan.atomic_text(Path(root) / 'case_plan.tsv', out.getvalue())
        lines = ['# Benchmark case plan', '', f"Cases: {len(cases)}; mode executions: {sum((len(c['modes']) for c in cases))}", '', '| ' + ' | '.join(fields) + ' |', '| ' + ' | '.join(('---' for _ in fields)) + ' |']
        lines += ['| ' + ' | '.join('' if c[k] is None else str(c[k]) for k in fields) + ' |' for c in rows]
        BenchmarkPlan.atomic_text(Path(root) / 'case_plan.md', '\n'.join(lines) + '\n')

    @staticmethod
    def read_plan(root):
        with (Path(root) / 'case_plan.tsv').open(newline='') as source:
            reader = csv.DictReader(source, delimiter='\t')
            fields = list(reader.fieldnames or ())
            # 旧计划带已删除的 lock_mode 列；读入时忽略，兼容历史 result 目录。
            legacy_lock_mode = 'lock_mode' in fields
            if legacy_lock_mode:
                fields.remove('lock_mode')
            expected = list(BenchmarkPlan.fields_for(fields))
            if 'affinity_txn_ratio' not in fields:
                expected.remove('affinity_txn_ratio')
                expected.remove('friend_seed')
            if 'id_reuse_window_size' not in fields:
                expected.remove('id_reuse_window_size')
            if 'id_reuse_prob' not in fields and 'id_reuse_window_size' not in fields:
                expected.remove('id_reuse_prob')
            if fields != expected:
                raise ValueError('Unsupported case_plan.tsv schema')
            cases = list(reader)
            if legacy_lock_mode:
                for case in cases:
                    case.pop('lock_mode', None)
        for case in cases:
            for key in BenchmarkPlan.INT_FIELDS:
                case[key] = int(case[key])
            for key in BenchmarkPlan.FLOAT_FIELDS:
                case[key] = float(case[key])
            case['local_ratio'] = float(case['local_ratio']) if case['local_ratio'] else None
            if 'id_reuse_prob' in fields:
                case['id_reuse_prob'] = float(case['id_reuse_prob']) if case['id_reuse_prob'] else None
            if 'id_reuse_window_size' in fields:
                case['id_reuse_window_size'] = int(case['id_reuse_window_size']) if case['id_reuse_window_size'] else None
            if 'affinity_txn_ratio' in fields:
                case['affinity_txn_ratio'] = float(case['affinity_txn_ratio']) if case['affinity_txn_ratio'] else None
                case['friend_seed'] = int(case['friend_seed']) if case['friend_seed'] else None
            if 'friend_anchor_reuse_prob' in fields:
                for key, cast in zip(ANCHOR_FIELDS, (float, int)):
                    case[key] = cast(case[key]) if case[key] else None
            if 'chat_session_ms' in fields:
                case['chat_session_ms'] = int(case['chat_session_ms']) if case['chat_session_ms'] else None
                case['chat_active_users'] = case['chat_active_users'] or None
            for key in (*TENANT_BASE_FIELDS, 'tenant_write_local_percent', *PPS_FIELDS):
                if key in fields:
                    case[key] = int(case[key])
            case['modes'] = case['modes'].split(',')
        return BenchmarkPlan.validate(cases, fields=fields)

    @staticmethod
    def result_path(root, case, mode):
        if mode not in case['modes']:
            raise ValueError('Mode is not in the saved case plan')
        return Path(root) / case['directory'] / mode

    @staticmethod
    def manifest(directory):
        try:
            return json.loads((Path(directory) / 'metadata.json').read_text())
        except (OSError, ValueError):
            return {}

    @staticmethod
    def complete(root, case, mode, run_fingerprint):
        return result_complete(BenchmarkPlan.result_path(root, case, mode), case, mode, run_fingerprint)

    @staticmethod
    def set_state(root, case, mode, run_fingerprint, status, error=None):
        directory = BenchmarkPlan.result_path(root, case, mode)
        data = BenchmarkPlan.manifest(directory)
        data.update(status=status, case_id=case['case_id'], case_name=case['directory'], bench_name=case['workload'], system_name=mode, node_count=case['nodes'], planned_case=case, run_fingerprint=run_fingerprint, case_fingerprint=fingerprint(case), updated_at=datetime.now(timezone.utc).isoformat())
        data.pop('error', None)
        if error:
            data['error'] = error
        BenchmarkPlan.atomic_json(directory / 'metadata.json', data)

    @staticmethod
    def begin(root, case, mode, run_fingerprint):
        BenchmarkPlan.set_state(root, case, mode, run_fingerprint, 'running')
        directory = BenchmarkPlan.result_path(root, case, mode)
        for pattern in (
            'summary_human.txt', 'summary_matrix.txt', 'stats.log', 'page_cost_*.tsv', 'page_cost_*.tsv.tmp', 'cost_model_access.tsv', 'cost_model_commit.tsv', 'hybrid_reply.json', 'hybrid/**/*.tsv',
            'hybrid/**/*.json', 'hybrid/**/complete', 'hybrid_rules.json', 'node*/result.txt',
            'node*/effective_config.json', 'node*/compute.out', 'node*/page_hold.tsv',
            'node*/page_cost.tsv', 'node*/page_cost_prewarm.tsv', 'node*/page_*.tsv.gz',
            'node*/page_*.tsv.gz.tmp', 'storage/storage_timing_stats.txt', 'storage/disk_io.jsonl',
            'storage/wal-batches.trace.zst', 'storage/storage_boot.log', 'storage/remote_boot.log',
        ):
            for old in directory.glob(pattern):
                old.unlink()

    @staticmethod
    def write_status(root, cases, statuses):
        out = io.StringIO()
        writer = csv.writer(out, delimiter='\t', lineterminator='\n')
        writer.writerow(('case_id', 'workload', 'mode', 'status', 'directory'))
        for case in cases:
            for mode in case['modes']:
                status = statuses.get((case['case_id'], mode), 'pending')
                writer.writerow((case['case_id'], case['workload'], mode, status, case['directory'] + '/' + mode))
        BenchmarkPlan.atomic_text(Path(root) / 'case_status.tsv', out.getvalue())

    @staticmethod
    @contextmanager
    def execution_lock(root):
        with (Path(root) / '.run.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError('This case plan is already running in another process') from None
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

plan = BenchmarkPlan


def parse_options(argv=None):
    parser = argparse.ArgumentParser(description='Plan or execute a fresh benchmark run.')
    parser.add_argument('--modes', nargs='+', choices=plan.MODES,
                        help='execution modes in order, e.g. --modes hybrid (defaults to modes)')
    hybrid_stage = parser.add_mutually_exclusive_group()
    hybrid_stage.add_argument('--hybrid-train-only', action='store_true',
                              help='export hybrid_rules.json after search and exit. --run-seconds is a timeout')
    hybrid_stage.add_argument('--hybrid-rules', type=Path, metavar='PATH',
                              help='run Hybrid with a saved rule file or training result directory, skipping search')
    parser.add_argument('--workloads', nargs='+', choices=WORKLOADS,
                        help='workloads for a new plan (defaults to bench_names)')
    parser.add_argument('--threads', type=int, dest='thread_num', help='workers per compute node')
    parser.add_argument('--write-txn-ratios', type=float, nargs='+',
                        help='write ratios (YCSB counts writes among ten operations)')
    parser.add_argument('--smallbank-accounts', type=int, help='account count for all SmallBank workloads')
    parser.add_argument('--pps-products', type=int, nargs='+',
                        help='PPS product counts, each a positive multiple of 3 (default 300 1500 6000)')
    parser.add_argument('--pps-from-plan', type=Path, metavar='PATH',
                        help='reuse the exact PPS catalog and point_updates from a result directory or config.json')
    parser.add_argument('--pps-seed', type=int, help='uint32 PPS catalog and request seed (default 42)')
    parser.add_argument('--pps-items', type=int, help='distinct parts per product (1..24, default 6)')
    parser.add_argument('--pps-external', type=int,
                        help='parts outside product ID modulo 3 per order (0..items, default -1: uniform catalog)')
    parser.add_argument('--zipf-theta', type=float, nargs='+', dest='zipfian_theta',
                        help='Zipf theta for regular workloads, keys within each YCSB tenant and SmallBank payees')
    parser.add_argument('--tenant-shared-percent', type=int,
                        help='percentage of transactions accessing shared tenants in ycsb-tenant (0..100, default 50)')
    parser.add_argument('--tenant-seed', type=int,
                        help='unsigned 32-bit seed for ycsb-tenant request streams (default 42)')
    parser.add_argument('--tenant-write-pattern', choices=TENANT_WRITE_PATTERNS,
                        help='ycsb-tenant writes by key partition: random (original default), matched (independent), '
                             'single (7) or split (5+2). The latter three use 10 distinct logical pages, '
                             '3 reads and 7 writes per transaction.')
    parser.add_argument('--tenant-write-local-percent', type=int,
                        help='single only: percent of transactions writing to the origin partition '
                             '(0..100, default: choose uniformly among all partitions)')
    parser.add_argument('--affinity-txn-ratios', '--affinity-txn-ratio', type=float, nargs='+',
                        help='*-friend probabilities (default 0.8, Fig. 6: 0 0.2 0.4 0.6 0.8 1)')
    locality = parser.add_mutually_exclusive_group()
    locality.add_argument('--friend-local-ratios', '--friend-local-ratio', type=float, nargs='+',
                          help='Home probabilities for independent anchor and non-friend draws '
                               '(default 0.5, 0 draws exclusively from other nodes)')
    locality.add_argument('--friend-global-anchors', action='store_true',
                          help='use the historical global anchor distribution and city graph')
    parser.add_argument('--friend-seed', type=int, help='shared graph seed for *-friend (default 42)')
    parser.add_argument('--chat-session-ms', type=int, help='actor session length for ycsb-friend-chat (default 1000 ms)')
    parser.add_argument('--chat-active-users', type=int, nargs='+', choices=range(1, 11),
                        help='active speakers per room, one value or a mixture (default 1 3)')
    parser.add_argument('--friend-workload-seed', type=int,
                        help='vary the Friend worker streams independently of the graph (default 0)')
    parser.add_argument('--friend-anchor-reuse-probs', type=float, nargs='+',
                        help='probabilities of choosing a recent first ID in *-friend (default 0)')
    parser.add_argument('--friend-anchor-reuse-window-size', type=int,
                        help='distinct first IDs retained per *-friend worker (default 64)')
    parser.add_argument('--friend-zipf-theta', type=float, nargs='+', dest='friend_zipfian_theta',
                        help='Zipf theta for *-friend (default 0.8, Fig. 4: 0.1 0.6 0.8 0.9 1.1)')
    parser.add_argument('--id-reuse-probs', '--id-reuse-prob', type=float, nargs='+',
                        help='one or more record ID reuse probabilities for YCSB/SmallBank (0..1; positive values require Zipfian access)')
    parser.add_argument('--id-reuse-window-size', type=int,
                        help='worker ID reuse window capacity for YCSB/SmallBank (positive integer)')
    parser.add_argument('--ycsb-shared-percent', type=int, choices=(0, 25, 50, 75, 100),
                        help='enable 3-node YCSB handoff, with this percentage switching per sweep instead of per second')
    parser.add_argument('--ycsb-page-bank', type=int, help='disjoint YCSB page set, numbered from 0')
    order = parser.add_mutually_exclusive_group()
    order.add_argument('--ycsb-shuffle', action='store_true',
                       help='shuffle the order of templates within each 16-transaction handoff sweep')
    order.add_argument('--ycsb-independent', action='store_true',
                       help='draw a template and a fast-page rotation independently with replacement for every transaction')
    parser.add_argument('--ycsb-swap-writes', type=int, choices=(0, 1, 2), default=0,
                        help='exchange writes between paired fast and slow templates (requires 50%% shared and five writes)')
    parser.add_argument('--candidate-pages', type=int,
                        help='maximum pages fixed during Hybrid calibration (1..8192, default 1000)')
    parser.add_argument('--calibration-group-percent', type=int,
                        help='budget for whole groups with --calibration-pages grouped (1..100, default 48)')
    parser.add_argument('--search-pages', type=int,
                        help='maximum pages in Hybrid joint search (1..8192, defaults to candidate_pages)')
    parser.add_argument('--min-page-gain-us', type=float,
                        help='minimum predicted net saving per attempt for a Hybrid candidate page')
    parser.add_argument('--baseline-seconds', type=int,
                        help='duration of the Hybrid all-Fusion baseline (1..3600)')
    parser.add_argument('--calibration-seconds', type=int,
                        help='duration of Hybrid fixed-page calibration (1..3600)')
    parser.add_argument('--feedback-seconds', type=int,
                        help='pilot the first Hybrid plan for 1..3600 seconds, then recalibrate and search once more')
    parser.add_argument('--feedback-min-samples', type=int,
                        help='minimum pilot samples to replace each cost (default 100)')
    parser.add_argument('--evaluation-seconds', type=int,
                        help='duration of Hybrid measurement after the optimized rules are published (1..3600)')
    parser.add_argument('--exclude-storage-fetch', action=argparse.BooleanOptionalAction,
                        help='subtract storage fetch RPC time from Hybrid page costs (default enabled)')
    parser.add_argument('--fix-all-page-keys', action=argparse.BooleanOptionalAction,
                        help='route every key on pages selected for calibration and evaluation (default enabled)')
    parser.add_argument('--validate-fusion', action=argparse.BooleanOptionalAction,
                        help='check the Hybrid plan against still-Fusion pages in calibration (default disabled)')
    parser.add_argument('--calibration-pages', choices=('weighted_random', 'hot', 'grouped'),
                        help='Hybrid calibration pages: weighted_random (default), hot, or co-written groups plus hot pages')
    parser.add_argument('--random-fraction', type=float,
                        help='fraction of pages for weighted_random in (0, 1] (default 0.5, ignored for hot and grouped)')
    parser.add_argument('--calibration-home', action='store_true',
                        help='price home-only commits from Hybrid calibration when enough samples exist')
    parser.add_argument('--min-home-samples', type=int,
                        help='minimum successful home-only commits for --calibration-home (default 100)')
    parser.add_argument('--plan-only', action='store_true', help='save case_plan.tsv/md without deployment or SSH')
    parser.add_argument('--dry-run', action='store_true', help='print the plan without running or writing files')
    parser.add_argument('--reuse-wal-files', action='store_true',
                        help='reuse WAL capacity across modes/cases in one isolated run. '
                             'No crash recovery: interrupted modes restart from fresh data.')
    parser.add_argument('--drain-storage-replay', action='store_true',
                        help='wait for final WAL replay and sync data pages for on-disk verification')
    parser.add_argument('--trace-wal', action='store_true', help='save storage WAL batch timings in the isolated benchmark runtime')
    parser.add_argument('--result-dir', type=Path, help='directory for a NEW plan; must not already exist')
    parser.add_argument('--drain-prewarm-replay', action='store_true',
                        help='wait for prewarm replay before measurement (old benchmark baseline)')
    parser.add_argument('--case-ids', type=int, nargs='+', help='run only these case IDs in a new directory')
    parser.add_argument('--run-mode', choices=('count', 'time'), help='count: attempts per worker; time: run seconds per node')
    parser.add_argument('--run-seconds', type=float, help='seconds to run each node in time mode')
    args = parser.parse_args(argv)
    if args.pps_from_plan:
        if any(getattr(args, k) is not None for k in PPS_FIELDS) or args.workloads not in (None, ['pps']):
            parser.error('--pps-from-plan supplies the PPS workload, dimensions and seed')
        args.workloads = ['pps']
    if args.min_page_gain_us is not None and (
            not math.isfinite(args.min_page_gain_us) or args.min_page_gain_us < 0):
        parser.error('--min-page-gain-us must be finite and nonnegative')
    if args.hybrid_train_only or args.hybrid_rules:
        args.modes = args.modes or ['hybrid']
        if 'hybrid' not in args.modes or (args.hybrid_train_only and set(args.modes) != {'hybrid'}):
            parser.error('Training requires --modes hybrid alone. Replay requires hybrid in --modes')
        if args.reuse_wal_files:
            parser.error('Separate Hybrid runs require a fresh WAL for every mode')
        if args.run_mode == 'count' or args.evaluation_seconds is not None:
            parser.error('Separate Hybrid runs use --run-mode time and --run-seconds')
        training_options = ('baseline_seconds', 'calibration_seconds', 'feedback_seconds', 'feedback_min_samples',
                            'candidate_pages', 'search_pages', 'calibration_pages', 'calibration_group_percent',
                            'exclude_storage_fetch', 'fix_all_page_keys', 'validate_fusion', 'min_home_samples',
                            'random_fraction', 'min_page_gain_us')
        if args.hybrid_rules and (args.calibration_home or any(getattr(args, k) is not None for k in training_options)):
            parser.error('Set sampling, calibration and search options when generating Hybrid rules')
    if args.pps_products is not None and any(n <= 0 or n % 3 for n in args.pps_products):
        parser.error('--pps-products must be positive multiples of 3')
    if args.pps_seed is not None and not 0 <= args.pps_seed < 2**32:
        parser.error('--pps-seed must be an unsigned 32-bit integer')
    if args.pps_items is not None and not 1 <= args.pps_items <= 24:
        parser.error('--pps-items must be in [1, 24]')
    if args.pps_external is not None and not -1 <= args.pps_external <= (args.pps_items or PPS_PARTS_PER_PRODUCT):
        parser.error('--pps-external must be -1 or between 0 and --pps-items')
    if args.zipfian_theta is not None and any(not math.isfinite(x) or x < 0 for x in args.zipfian_theta):
        parser.error('--zipf-theta must contain finite, nonnegative values')
    if args.tenant_shared_percent is not None and not 0 <= args.tenant_shared_percent <= 100:
        parser.error('--tenant-shared-percent must be an integer in [0, 100]')
    if args.tenant_seed is not None and not 0 <= args.tenant_seed < 2**32:
        parser.error('--tenant-seed must be an unsigned 32-bit integer')
    if args.tenant_write_local_percent is not None and not 0 <= args.tenant_write_local_percent <= 100:
        parser.error('--tenant-write-local-percent must be an integer in [0, 100]')
    if args.ycsb_shared_percent is None and (args.ycsb_page_bank is not None or args.ycsb_shuffle or args.ycsb_independent):
        parser.error('YCSB handoff options require --ycsb-shared-percent')
    if args.ycsb_page_bank is not None and args.ycsb_page_bank < 0:
        parser.error('--ycsb-page-bank must be nonnegative')
    if args.ycsb_swap_writes and args.ycsb_shared_percent != 50:
        parser.error('exchanging writes requires --ycsb-shared-percent 50')
    if args.ycsb_shared_percent is not None and any(args.id_reuse_probs or ()):
        parser.error('YCSB handoff cannot be combined with ID reuse')
    if args.friend_workload_seed is not None and not 0 <= args.friend_workload_seed < 2**32:
        parser.error('--friend-workload-seed must be an unsigned 32-bit integer')
    if args.case_ids is not None:
        if any(case_id < 1 for case_id in args.case_ids):
            parser.error('--case-ids must be positive')
        args.case_ids = list(dict.fromkeys(args.case_ids))
    if args.id_reuse_window_size is not None and args.id_reuse_window_size < 1:
        parser.error('--id-reuse-window-size must be a positive integer')
    if args.candidate_pages is not None and not 1 <= args.candidate_pages <= 8192:
        parser.error('--candidate-pages must be in [1, 8192]')
    if args.calibration_group_percent is not None:
        if args.calibration_pages != 'grouped' or not 1 <= args.calibration_group_percent <= 100:
            parser.error('--calibration-group-percent requires grouped calibration and a value in [1, 100]')
    if args.search_pages is not None and not 1 <= args.search_pages <= 8192:
        parser.error('--search-pages must be in [1, 8192]')
    for phase in ('baseline', 'calibration', 'feedback', 'evaluation'):
        seconds = getattr(args, phase + '_seconds')
        if seconds is not None and not 1 <= seconds <= 3600:
            parser.error(f'--{phase}-seconds must be in [1, 3600]')
    if args.feedback_min_samples is not None and (
            not args.feedback_seconds or not 1 <= args.feedback_min_samples < 2**32):
        parser.error('--feedback-min-samples requires --feedback-seconds and a positive 32-bit integer')
    if args.random_fraction is not None and not 0 < args.random_fraction <= 1:
        parser.error('--random-fraction must be in (0, 1]')
    if args.min_home_samples is not None and not 1 <= args.min_home_samples < 2**64:
        parser.error('--min-home-samples must be a positive 64-bit unsigned integer')
    return args


def apply_calibration_options(options, args):
    for key in ('candidate_pages', 'calibration_group_percent', 'search_pages', 'min_page_gain_us',
                'baseline_seconds', 'calibration_seconds', 'feedback_seconds', 'feedback_min_samples', 'evaluation_seconds',
                'exclude_storage_fetch', 'fix_all_page_keys', 'validate_fusion'):
        value = getattr(args, key)
        if value is not None:
            options[key] = value
    if args.calibration_pages is not None:
        options['calibration_hot_pages'] = args.calibration_pages in ('hot', 'grouped')
        if args.calibration_pages == 'grouped':
            options['calibration_grouped_pages'] = True
        else:
            options.pop('calibration_grouped_pages', None)
    if args.random_fraction is not None and not options.get('calibration_hot_pages'):
        options['random_fraction'] = args.random_fraction
    if args.calibration_home:
        options['calibration_home'] = True
    if args.min_home_samples is not None:
        options['min_home_samples'] = args.min_home_samples
    # Preserve the original plan and its fingerprint when the server defaults apply.
    if all(options.get(k, v) == v for k, v in _CALIBRATION_DEFAULTS.items()):
        for key in _CALIBRATION_DEFAULTS:
            options.pop(key, None)


def check_hybrid_duration(case, options):
    minimum = (options['baseline_seconds'] + options['calibration_seconds'] +
               options.get('feedback_seconds', 0) + options['evaluation_seconds'] + 5)
    if case['run_mode'] != 'time' or case['run_seconds'] < minimum:
        raise ValueError(f'Hybrid requires time mode and run_seconds >= {minimum}; allow extra time for search')


def prepare_plan(args, current):
    cases = plan.generate(current, len(compute_server_hostnames))
    root = (args.result_dir or Path(workspace, result_root_name,
            'benchmark_results_' + time.strftime('%Y%m%d_%H%M%S', time.localtime()))).resolve()
    if args.hybrid_train_only:
        for case in cases:
            check_hybrid_duration(case, current['config']['compute_node_config.json']['hybrid_pipeline'])
    if args.hybrid_rules:
        contexts = {str(c['case_id']): hybrid_context(current['config'], c) for c in cases
                    if not args.case_ids or c['case_id'] in args.case_ids}
        # Freeze the actual placements in config.json. Deployment never rereads the input file.
        current['config'][hybrid_rules.RULE_FILE] = hybrid_rules.load(args.hybrid_rules, contexts)
    identity = dict(config=current['config'], source=current['source_fingerprint'],
                    cases=cases, storage_final_replay=current['storage_final_replay'],
                    storage_prewarm_replay=current['storage_prewarm_replay'])
    if current.get('reuse_wal_files'):
        identity['reuse_wal_files'] = True
    if 'compile_opt_level' in current:
        identity['compile_opt_level'] = current['compile_opt_level']
    run_fingerprint = fingerprint(identity)
    saved = dict(current, plan_fingerprint=fingerprint(cases),
                 run_fingerprint=run_fingerprint)
    if not args.dry_run:
        root.mkdir(parents=True, exist_ok=False)
        plan.write_plan(root, cases)
        plan.atomic_json(root / 'config.json', saved)
        plan.write_status(root, cases, {})
    return root, cases, saved, run_fingerprint


def compute_opt_arg():
    if compile_opt_level not in ('O0', 'O1', 'O2'):
        raise ValueError('compile_opt_level must be O0, O1 or O2')
    return f'-DCOMPILE_OPT_LEVEL:STRING={compile_opt_level}'


def configure_compute_build(build):
    arg = compute_opt_arg()
    cache = build / 'CMakeCache.txt'
    if not cache.exists() or f'COMPILE_OPT_LEVEL:STRING={compile_opt_level}' not in cache.read_text().splitlines():
        subprocess.run(['cmake', '-S', workspace, '-B', str(build), arg], check=True)


def prepare_compute_build(result_dir):
    """Refresh the benchmark host's compute executable before distributing it."""
    build = Path(workspace, 'build')
    configure_compute_build(build)
    subprocess.run(['cmake', '--build', str(build), '--target', 'compute_server', 'storage_pool', 'remote_node',
                    '--parallel', '4'], check=True)
    binary = build / 'compute_server/compute_server'
    flags_file = build / 'compute_server/CMakeFiles/compute_server.dir/flags.make'
    flags = next(line.partition('=')[2].strip() for line in flags_file.read_text().splitlines()
                 if line.startswith('CXX_FLAGS ='))
    options = [arg for arg in shlex.split(flags) if arg.startswith('-O')]
    if options != [f'-{compile_opt_level}'] or '-DNDEBUG' in flags or '-DDEBUG' not in flags:
        raise RuntimeError(f'Expected -{compile_opt_level} compute build with checks, got {flags}')
    digest = hashlib.sha256()
    with binary.open('rb') as image:
        for chunk in iter(lambda: image.read(1024 * 1024), b''):
            digest.update(chunk)
    atomic_json(result_dir / 'compute_build.json',
                dict(binary=str(binary), compile_opt_level=compile_opt_level, sha256=digest.hexdigest(), cxx_flags=flags))
    logging.info('Compute build %s (-%s, SHA256 %s)', binary, compile_opt_level, digest.hexdigest())


def pps_catalog(count, seed, items, external):
    rng = random.Random(seed)
    if external == -1:
        # Keep the original uniform catalog byte-for-byte for six parts.
        return [rng.sample(range(PPS_PARTS), items) for _ in range(count)]
    local = [range(home, PPS_PARTS, 3) for home in range(3)]
    away = [[key for key in range(PPS_PARTS) if key % 3 != home] for home in range(3)]
    catalog = []
    for product in range(count):
        home = product % 3
        parts = rng.sample(away[home], external) + rng.sample(local[home], items - external)
        rng.shuffle(parts)
        catalog.append(parts)
    return catalog


def read_pps_plan(path):
    # Historical T0 and T100 runs used different catalogs with identical CLI
    # parameters. Only take workload data, never cluster or WAL settings.
    saved = json.loads((path / 'config.json' if path.is_dir() else path).read_text())
    if saved.get('bench_names') != [PPS_WORKLOAD]:
        raise ValueError('Expected a PPS benchmark plan')
    source = saved['config']['ycsb_config.json']['ycsb']
    catalog = source['pps_catalog']
    products, items = saved['pps_products'], source['pps_items']
    if (not products or any(type(p) is not int or p < 3 or p % 3 for p in products)
            or type(items) is not int or not 1 <= items <= 24 or not isinstance(catalog, list)
            or len(catalog) != max(products) or len(catalog) != source['pps_products']
            or any(not isinstance(row, list) or len(row) != items or
                   any(type(key) is not int or not 0 <= key < PPS_PARTS for key in row)
                   or len(set(row)) != items for row in catalog)):
        raise ValueError('Invalid PPS catalog in saved plan')
    if 'point_updates' in source and (type(source['point_updates']) is not int
                                      or not 0 <= source['point_updates'] <= items):
        raise ValueError('Invalid PPS point_updates in saved plan')
    return products, source


def configure_pps(args, settings):
    if settings['bench_names'] != [PPS_WORKLOAD]:
        if PPS_WORKLOAD in settings['bench_names'] or any(getattr(args, k) is not None for k in PPS_FIELDS):
            raise ValueError('Select --workloads pps alone for PPS options')
        return
    if (any(args.id_reuse_probs or ()) or args.zipfian_theta is not None
            or any(r != 1 for r in args.write_txn_ratios or ()) or args.friend_global_anchors
            or any(getattr(args, k) is not None for k in ('friend_seed', 'friend_workload_seed',
                'friend_local_ratios', 'friend_zipfian_theta', 'friend_anchor_reuse_probs',
                'friend_anchor_reuse_window_size', 'affinity_txn_ratios'))):
        raise ValueError('PPS uses local products, uniform requests and OrderProduct only')
    products = list(dict.fromkeys(args.pps_products or [300, 1500, 6000]))
    seed = args.pps_seed if args.pps_seed is not None else 42
    items = args.pps_items if args.pps_items is not None else PPS_PARTS_PER_PRODUCT
    external = args.pps_external if args.pps_external is not None else -1
    if args.pps_from_plan:
        products, source = read_pps_plan(args.pps_from_plan)
        seed, items, external = source['pps_seed'], source['pps_items'], source['pps_external']
    settings.update(pps_products=products, local_ratios=[1.0], write_txn_ratios=[1.0],
                    use_zipfian=False, id_reuse_probs=[0.0])
    files = settings['config']
    pipeline = files['compute_node_config.json']['hybrid_pipeline']
    for key in ('baseline_seconds', 'calibration_seconds', 'evaluation_seconds'):
        if getattr(args, key) is None:
            pipeline[key] = 30
    if args.run_seconds is None:
        settings['run_seconds'] = 420 if 'hybrid' in settings['modes'] else 30
    files['storage_node_config.json']['local_storage_node']['random_generate'] = False
    ycsb = files['ycsb_config.json']['ycsb']
    if any(k.startswith(('tenant_', 'chat_', 'handoff_')) for k in ycsb):
        raise ValueError('PPS cannot be combined with a YCSB generator')
    # Freeze a single catalog in the plan. The order reads its product row
    # first, then updates exactly the listed inventory rows.
    count = max(products)
    if args.pps_from_plan:
        catalog = source['pps_catalog']
        ycsb.pop('point_updates', None)
        if 'point_updates' in source:
            ycsb['point_updates'] = source['point_updates']
    else:
        catalog = pps_catalog(count, seed, items, external)
    ycsb.update(pps_products=count, pps_seed=seed, pps_catalog=catalog, num_record=PPS_PARTS + count,
                pps_items=items, pps_external=external,
                use_zipfian=0, write_owner_count=0, id_reuse_prob=0.0, read_percent=0, write_percent=100)


def configure_tenant(args, settings):
    if settings['bench_names'] != [TENANT_WORKLOAD]:
        if TENANT_WORKLOAD in settings['bench_names'] or any(getattr(args, k) is not None for k in TENANT_FIELDS):
            raise ValueError('Select --workloads ycsb-tenant alone for tenant options')
        return
    if any(args.id_reuse_probs or ()):
        raise ValueError('YCSB tenant cannot be combined with ID reuse')
    if args.friend_global_anchors or any(getattr(args, key) is not None for key in (
            'friend_seed', 'friend_workload_seed', 'friend_local_ratios', 'friend_zipfian_theta',
            'friend_anchor_reuse_probs', 'friend_anchor_reuse_window_size', 'affinity_txn_ratios')):
        raise ValueError('YCSB tenant cannot be combined with Friend options')
    shared = args.tenant_shared_percent if args.tenant_shared_percent is not None else 50
    seed = args.tenant_seed if args.tenant_seed is not None else 42
    write_pattern = args.tenant_write_pattern or 'random'
    default_ratio = 0.5 if write_pattern == 'random' else 0.7
    # A shared tenant receives half its requests from its primary node.
    settings.update(local_ratios=[1 - shared / 200], use_zipfian=True, id_reuse_probs=[0.0],
                    write_txn_ratios=list(dict.fromkeys(args.write_txn_ratios or [default_ratio])))
    files = settings['config']
    pipeline = files['compute_node_config.json']['hybrid_pipeline']
    for key in ('baseline_seconds', 'calibration_seconds', 'evaluation_seconds'):
        if getattr(args, key) is None:
            pipeline[key] = 30
    # Time spent exporting, searching and publishing is outside the three windows.
    if args.run_seconds is None:
        settings['run_seconds'] = 420 if 'hybrid' in settings['modes'] else 30
    files['storage_node_config.json']['local_storage_node']['random_generate'] = False
    tenant = files['ycsb_config.json']['ycsb']
    tenant.update(num_record=TENANT_ROWS, tenant_shared_percent=shared, tenant_seed=seed,
                  use_zipfian=1, id_reuse_prob=0.0, zipf_theta=settings['zipfian_theta'][0])
    # Leave the original plan, directory and workload JSON unchanged for random writes.
    if write_pattern == 'random':
        tenant.pop('tenant_write_pattern', None)
    else:
        tenant['tenant_write_pattern'] = write_pattern
    if args.tenant_write_local_percent is None:
        tenant.pop('tenant_write_local_percent', None)
    else:
        tenant['tenant_write_local_percent'] = args.tenant_write_local_percent


def main(argv=None):
    args = parse_options(argv)
    compute_opt_arg()  # Reject a typo before creating results or deploying.
    current = run_settings()
    if args.modes:
        current['modes'] = list(dict.fromkeys(args.modes))
    pipeline = current['config'].get('compute_node_config.json', {}).get('hybrid_pipeline')
    if pipeline is not None:
        apply_calibration_options(pipeline, args)
    if args.friend_workload_seed is not None:
        local = current['config']['compute_node_config.json']['local_compute_node']
        local['friend_workload_seed'] = args.friend_workload_seed
    if args.reuse_wal_files:
        current['reuse_wal_files'] = True
    if args.smallbank_accounts is not None:
        current['config']['smallbank_config.json']['smallbank']['num_accounts'] = args.smallbank_accounts
    if args.zipfian_theta is not None:
        current.update(use_zipfian=True, zipfian_theta=list(dict.fromkeys(args.zipfian_theta)))
    for name in ('affinity_txn_ratios', 'friend_local_ratios', 'friend_seed', 'friend_zipfian_theta', 'thread_num',
                 'friend_anchor_reuse_probs', 'friend_anchor_reuse_window_size', 'write_txn_ratios'):
        if getattr(args, name) is not None:
            current[name] = getattr(args, name)
    if args.id_reuse_probs is not None:
        current['id_reuse_probs'] = args.id_reuse_probs
    if args.id_reuse_window_size is not None:
        current['id_reuse_window_size'] = args.id_reuse_window_size
    if args.drain_prewarm_replay:
        current['storage_prewarm_replay'] = 'drain'
    if args.drain_storage_replay:
        current['storage_final_replay'] = 'drain'
    if args.trace_wal:
        current['trace_wal_batches'] = True
    if args.workloads:
        current['bench_names'] = list(dict.fromkeys(args.workloads))
    configure_tenant(args, current)
    configure_pps(args, current)
    if args.hybrid_train_only or args.hybrid_rules:
        current['run_mode'] = 'time'
        if args.hybrid_train_only:
            pipeline.update(train_only=True, evaluation_seconds=0)
            if args.run_seconds is None:
                current['run_seconds'] = (pipeline['baseline_seconds'] + pipeline['calibration_seconds']
                                          + pipeline.get('feedback_seconds', 0) + 330)
        elif args.run_seconds is None:
            current['run_seconds'] = run_seconds
    if set(current['bench_names']) <= set(CHAT_WORKLOADS) and args.id_reuse_probs is None:
        # The ordinary YCSB default would otherwise request a reuse window.
        current['id_reuse_probs'] = [0.0]
    if args.chat_session_ms is not None or args.chat_active_users is not None:
        if not set(CHAT_WORKLOADS).intersection(current['bench_names']):
            raise ValueError('Chat options require a chat workload')
        if args.chat_session_ms is not None:
            current['chat_session_ms'] = args.chat_session_ms
        if args.chat_active_users is not None:
            current['chat_active_users'] = sorted(args.chat_active_users)
    if all(name in AFFINITY_WORKLOADS for name in current['bench_names']):
        current.pop('local_ratios', None)
    if args.friend_global_anchors or not set(AFFINITY_WORKLOADS).intersection(current['bench_names']):
        current.pop('friend_local_ratios', None)
    for name in ('run_mode', 'run_seconds'):
        value = getattr(args, name)
        if value is not None:
            current[name] = value
    if args.ycsb_shared_percent is not None:
        if current['bench_names'] != ['ycsb']:
            raise ValueError('YCSB handoff requires --workloads ycsb')
        ycsb = current['config']['ycsb_config.json']['ycsb']
        if ycsb.get('write_owner_count'):
            raise ValueError('YCSB handoff requires write_owner_count=0')
        if args.ycsb_swap_writes and set(current['write_txn_ratios']) != {0.5}:
            raise ValueError('exchanging writes requires --write-txn-ratios 0.5')
        # The template, not the ordinary per-key locality sampler, selects all keys.
        current.update(id_reuse_probs=[0.0], local_ratios=[0.5], use_zipfian=False)
        ycsb.update(handoff_shared_percent=args.ycsb_shared_percent, handoff_page_bank=args.ycsb_page_bank or 0,
                    handoff_shuffle=int(args.ycsb_shuffle), handoff_swap_writes=args.ycsb_swap_writes,
                    handoff_independent=int(args.ycsb_independent), use_zipfian=0, id_reuse_prob=0.0)
    result_dir, cases, settings, run_fingerprint = prepare_plan(args, current)
    selected_ids = set(args.case_ids) if args.case_ids else None
    if selected_ids is not None:
        unknown = selected_ids - {case['case_id'] for case in cases}
        if unknown:
            raise ValueError(f'--case-ids not in the plan: {sorted(unknown)}')
        logging.info('Selected case IDs: %s', sorted(selected_ids))
    logging.info('Case plan: %s (%d cases, %d mode executions)', result_dir / 'case_plan.tsv',
                 len(cases), sum(len(c['modes']) for c in cases))
    if args.dry_run:
        for case in cases:
            if selected_ids is None or case['case_id'] in selected_ids:
                print(f"{case['directory']}: {','.join(case['modes'])}")
        return
    with plan.execution_lock(result_dir), ExitStack() as deployment:
        if args.plan_only:
            logging.info('Plan saved; no deployment or SSH performed.')
            return
        statuses = {}
        rows = []
        pending = [(c, m) for c in cases if selected_ids is None or c['case_id'] in selected_ids
                   for m in c['modes']]
        node_count = len(compute_server_hostnames)
        if not node_count or any(len(v) != node_count for v in
                (compute_server_ports, compute_server_usernames, compute_server_passwords)):
            raise ValueError('Compute SSH configuration does not match the planned nodes')
        if any(c['nodes'] != node_count for c, _ in pending):
            raise ValueError('Node count differs from the saved plan')
        if settings.get('reuse_wal_files') and not use_isolated_workspace:
            raise ValueError('--reuse-wal-files requires the isolated benchmark workspace')
        load_ssh_dependency()
        execute_case = run_case_mode
        if use_isolated_workspace:
            from tools.benchmark.aliyun_runtime import execution
            prepare_compute_build(result_dir)
            execute_case = deployment.enter_context(execution(sys.modules[__name__], result_dir))
        elif os.environ.get('AUTO_BOOTSTRAP', '1') != '0':
            bootstrap_cluster()
        for case, mode in pending:
            logging.info('Running case %03d/%03d, mode=%s', case['case_id'], len(cases), mode)
            key = (case['case_id'], mode)
            plan.begin(result_dir, case, mode, run_fingerprint)
            statuses[key] = 'running'
            try:
                plan.write_status(result_dir, cases, statuses)
                _, overview = execute_case(result_dir, case, mode, settings, run_fingerprint)
                if not plan.complete(result_dir, case, mode, run_fingerprint):
                    raise RuntimeError('Case output is incomplete or transaction counts do not match the plan')
                # write_stats already computed this row. Only small, in-memory
                # summaries are serialized again, never the historical raw data.
                rows.append(overview)
                table = io.StringIO()
                # A single plan may contain both legacy and chat workloads.
                columns = list(dict.fromkeys(key for row in rows for key in row))
                writer = csv.DictWriter(table, fieldnames=columns)
                writer.writeheader()
                writer.writerows(sorted(rows, key=lambda row: row['source']))
                plan.atomic_text(result_dir / ('training.csv' if args.hybrid_train_only else 'comparison.csv'),
                                 table.getvalue())
                statuses[key] = 'complete'
                logging.info('%s/%s done; see stats.log', case['directory'], mode)
            except BaseException as error:
                status = 'interrupted' if isinstance(error, (KeyboardInterrupt, SystemExit)) else 'failed'
                statuses[key] = status
                plan.set_state(result_dir, case, mode, run_fingerprint, status, type(error).__name__)
                raise
            finally:
                plan.write_status(result_dir, cases, statuses)
        logging.info('Selected cases completed; results: %s', result_dir)


# SSH 端口和凭据沿用 JSON / 环境变量，节点地址使用脚本顶部配置。
compute_server_hostnames, compute_server_ports, compute_server_usernames, compute_server_passwords = load_compute_server_ssh_config()


if __name__ == '__main__':
    main()
