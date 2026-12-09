#!/usr/bin/env python3
"""P5 2PC / mix MVCC integration on one Linux host: two or three compute nodes, one
storage node and one remote/meta node. The driver uses explicit control events
(install gates, commit timestamp gates, paused WAL flushes) instead of sleeps to
establish ordering. Fresh data, epoch and ports for every run.

Mode 2 covers the ordinary 2PC variant selected by --variant. Mode 4 covers the
per-key MIX paths. The harness can select a remote row, all remote candidates,
or the configured Zipf policy for each transaction.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import threading
import time

p = argparse.ArgumentParser()
p.add_argument('--source', type=Path, required=True)
p.add_argument('--output', type=Path, required=True)
p.add_argument('--mode', type=int, choices=[2, 4], default=2)
p.add_argument('--nodes', type=int, choices=[2, 3], default=2)
p.add_argument('--variant', choices=['2pc', '2pc-cornus', '2pc-cornus-opt'], default='2pc')
p.add_argument('--crash-recovery', action='store_true')
p.add_argument('--bench', choices=['ycsb'], default='ycsb')
p.add_argument('--undo-pages', type=int, default=32)
a = p.parse_args()
if a.mode == 2 and a.nodes != 2:
    p.error('the modulo-layout checks use two nodes')
a.source = a.source.resolve()
a.output = a.output.resolve()
a.output.mkdir(parents=True, exist_ok=False)
OUT = a.output
shutil.copytree(a.source / 'config', OUT / 'config')
shutil.copytree(a.source / 'workload/tpcc/tpcc_tables', OUT / 'workload/tpcc/tpcc_tables')

ports = []
sockets = []
for _ in range(2 * a.nodes + 4):
    s = socket.socket(); s.bind(('127.0.0.1', 0)); ports.append(s.getsockname()[1]); sockets.append(s)
compute_ports = ports[:a.nodes]
control_ports = ports[a.nodes:2 * a.nodes]
remote, remote_meta, storage, storage_meta = ports[2 * a.nodes:]
cfg = json.loads((OUT / 'config/compute_node_config.json').read_text())
if a.mode == 4:
    cfg['hot_key_top_n'] = 1  # Put the hot/cold boundary inside one YCSB page.
cfg.update(mvcc_epoch=hashlib.sha256(str(OUT).encode()).hexdigest()[:16],
           undo_buffer_pool_size_pages=a.undo_pages, undo_lock_table_initial_capacity=16,
           buffer_pool_size=('16kB' if a.mode == 2 else '128kB'), use_rdma=False, push_page_with_scheduler=0,
           partition_size_per_table=8, log_flush_interval_ms=3, log_flush_batch_trigger=16)
cfg['local_compute_node'].update(machine_id=0, thread_num_per_machine=2, coroutine_num=1,
    txn_system=a.mode, generate_log=1, parallel_page_fetch=1, benchmark_run_mode='count', batch_size=16,
    two_pc_variant=a.variant, cornus_prepare_commit=0)
cfg.setdefault('hybrid_cost_model', {})['enabled'] = 0
cfg['remote_compute_nodes'] = dict(remote_compute_node_ips=['127.0.0.1'] * a.nodes,
                                   remote_compute_node_port=compute_ports)
cfg['remote_server_nodes'] = dict(remote_server_node_ips=['127.0.0.1'],
                                  remote_server_node_port=[remote],
                                  remote_server_node_meta_port=[remote_meta])
cfg['remote_storage_nodes'] = dict(remote_storage_node_ips=['127.0.0.1'],
                                   remote_storage_node_rpc_port=[storage],
                                   remote_storage_node_meta_port=[storage_meta])
def put(name, data): (OUT / name).write_text(json.dumps(data, indent=2) + '\n')
put('config/compute_node_config.json', cfg)
put('config/remote_server_config.json', {'local_server_node': {'local_rpc_port': remote, 'local_meta_port': remote_meta}})
put('config/storage_node_config.json', {'local_storage_node': dict(machine_num=1, machine_id=0, local_rpc_port=storage, local_meta_port=storage_meta, random_generate=(a.mode == 2), page_read_io='buffered')})
for bench in ['ycsb', 'smallbank', 'tpcc']:
    name = f'config/{bench}_config.json'
    c = json.loads((OUT / name).read_text())
    c[bench]['attempted_num'] = 100
    if bench == 'ycsb': c[bench].update(num_record=2000, num_hot_record=100)
    if bench == 'smallbank': c[bench].update(num_accounts=2000, num_hot_accounts=100)
    put(name, c)
for s in sockets: s.close()

children = {}
files = []
commands = {}
def launch(name, command, cwd):
    directory = OUT / 'run' / cwd
    directory.mkdir(parents=True, exist_ok=True)
    output = open(OUT / (name + '.log'), 'a'); files.append(output)
    commands[name] = command
    children[name] = subprocess.Popen(command, cwd=directory, stdout=output,
                                      stderr=subprocess.STDOUT, start_new_session=True)
def listening(port):
    for path in ['/proc/net/tcp', '/proc/net/tcp6']:
        for line in Path(path).read_text().splitlines()[1:]:
            cols = line.split()
            if int(cols[1].split(':')[1], 16) == port and cols[3] == '0A': return True
    return False
trace_file = open(OUT / 'control-trace.log', 'a', buffering=1)
trace_lock = threading.Lock()
def trace(message):
    with trace_lock:
        trace_file.write(message + '\n')
class Node:
    def __init__(self, port):
        self.port = port
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=180)
        self.file = self.sock.makefile('rb')
    def cmd(self, line):
        trace(f'{self.port} -> {line}')
        self.sock.sendall((line + '\n').encode())
        reply = self.file.readline()
        assert reply, f'control connection closed after {line}'
        text = reply.decode().rstrip('\n')
        trace(f'{self.port} <- {text}')
        return text
    def try_cmd(self, line):
        try: return self.cmd(line)
        except (BrokenPipeError, ConnectionResetError): return None
    def close(self):
        try: self.file.close(); self.sock.close()
        except OSError: pass

result = {'mode': a.mode, 'nodes': a.nodes, 'variant': a.variant, 'ports': ports, 'undo_pages': a.undo_pages,
          'commands': commands, 'checks': []}
def check(condition, message):
    result['checks'].append({'ok': bool(condition), 'message': message})
    assert condition, message

def parse_kv(reply):
    assert reply.startswith('OK '), reply
    out = {}
    for token in reply[3:].split():
        k, v = token.split('=', 1)
        out[k] = int(v)
    return out

def begin(node, branch="2pc"):
    reply = node.cmd('BEGIN'); parts = reply.split()
    assert parts[0] == 'OK' and len(parts) == 4, reply
    tx = {'handle': int(parts[1]), 'snapshot': int(parts[2]), 'local': int(parts[3]), 'node': node}
    if a.mode == 4 and branch is not None:
        assert node.cmd(f"FORCE {tx['handle']} {branch}") == 'OK'
    return tx
def read(node, tx, table, key):
    reply = node.cmd(f"READ {tx['handle']} {table} {key}")
    assert reply.startswith('VALUE ') or reply == 'NOTFOUND', reply
    return None if reply == 'NOTFOUND' else int(reply.split()[1])
def write(node, tx, table, key, value):
    return node.cmd(f"WRITE {tx['handle']} {table} {key} {value}")
def delete(node, tx, table, key):
    return node.cmd(f"DELETE {tx['handle']} {table} {key}")
def commit(node, tx):
    reply = node.cmd(f"COMMIT {tx['handle']}")
    assert reply.startswith('OK '), reply
    return int(reply.split()[1])
def commit_async(node, tx):
    reply = node.cmd(f"COMMIT_ASYNC {tx['handle']}")
    assert reply.startswith('OK '), reply
    return int(reply.split()[1])
def abort(node, tx):
    assert node.cmd(f"ABORT {tx['handle']}") == 'OK'
def stats(node):
    return parse_kv(node.cmd('STATS'))
def check_commit_wait(node, before, label):
    after = stats(node)
    check(after['commit_wal_waits'] == before['commit_wal_waits'] + 1 and
          after['commit_wal_samples'] == before['commit_wal_samples'] + 1,
          f'{label}: one WAL wait and one detailed sample')
    rpc, write, sync = (after[k] - before[k] for k in
                        ('commit_wal_rpc_ns', 'commit_wal_write_ns', 'commit_wal_sync_ns'))
    check(write > 0 and sync > 0 and rpc >= write + sync, f'{label}: measured batch RPC, write and sync')

def current(node, table, key):
    reply = node.cmd(f'CURRENT {table} {key}')
    assert reply.startswith('OK '), reply
    parts = reply[3:].split()
    fields = {'value': int(parts[0])}
    for token in parts[1:]:
        k, v = token.split('=', 1)
        fields[k] = int(v)
    return fields
def read_row(node, table, key):
    tx = begin(node)
    value = read(node, tx, table, key)
    abort(node, tx)
    return value

def start_cluster():
    launch('remote', [str(a.source / 'build/remote_server/remote_node'), a.bench], 'remote_server')
    launch('storage', [str(a.source / 'build/storage_server/storage_pool'), a.bench], 'storage_server')
    deadline = time.monotonic() + 180
    while not all(listening(port) for port in [remote, remote_meta, storage, storage_meta]):
        assert all(child.poll() is None for child in children.values()), 'server exited before readiness'
        assert time.monotonic() < deadline, 'server readiness timeout'
        time.sleep(0.05)
    for node in range(a.nodes):
        launch(f'node{node}', [str(a.source / 'build/tests/lazy_mvcc_cluster_node'),
                               a.bench, str(node), str(control_ports[node]), str(a.mode)], f'node{node}')
        if node + 1 < a.nodes:
            # Storage reopens its metadata listener after serving each compute
            # node. A simultaneous connect can be reset with the old listener.
            while not (listening(compute_ports[node]) and listening(storage_meta)):
                assert all(child.poll() is None for child in children.values()), 'node failed during metadata startup'
                assert time.monotonic() < deadline, 'metadata handshake timeout'
                time.sleep(0.05)
    deadline = time.monotonic() + 120
    nodes = [None] * a.nodes
    while None in nodes:
        assert all(child.poll() is None for child in children.values()), 'compute exited before readiness'
        assert time.monotonic() < deadline, 'control readiness timeout'
        for n in range(a.nodes):
            if nodes[n] is not None: continue
            try: nodes[n] = Node(control_ports[n])
            except OSError: pass
        if None in nodes: time.sleep(0.05)
    return nodes

def crash_and_restart(nodes):
    for name in children:
        os.killpg(children[name].pid, signal.SIGKILL)
    for child in children.values(): child.wait(timeout=15)
    children.clear()
    for node in nodes: node.close()
    return start_cluster()

try:
    nodes = start_cluster()
    n0, n1 = nodes[:2]
    T = 0
    key0 = int(n1.cmd(f'KEY_ON_NODE {T} 0').split()[1])
    key1 = int(n1.cmd(f'KEY_ON_NODE {T} 1').split()[1])
    check(key0 != key1, 'the transfer uses two distinct rows')
    check(int(n1.cmd(f'OWNER {T} {key0}').split()[1]) == 0, 'first key is owned by node 0')
    check(int(n1.cmd(f'OWNER {T} {key1}').split()[1]) == 1, 'second key is owned by node 1')

    # Publication must complete while the abort record is still buffered.
    tx = begin(n0)
    n0.cmd('PAUSE_FLUSH')
    try:
        n0.cmd('FLUSH')
        before = stats(n0)
        abort(n0, tx)
        after = stats(n0)
        check(after['current_lsn'] == before['current_lsn'] + 1 and
              after['persisted_lsn'] == before['persisted_lsn'] and
              after['abort_wal_waits'] == before['abort_wal_waits'],
              'empty abort enqueues one record without waiting for WAL')
        check(n1.cmd(f"QUERY_STATUS 0 {tx['local']}") == 'FOUND ABORTED 0',
              'peer sees the buffered abort')
    finally:
        n0.cmd('RESUME_FLUSH')

    initial = [read_row(n0, T, key0), read_row(n1, T, key1)]
    tx = begin(n0)
    check(write(n0, tx, T, key0, initial[0] + 1) == 'OK' and
          write(n0, tx, T, key1, initial[1] - 1) == 'OK', 'local and remote grants before abort')
    n1.cmd('HOLD_INSTALL release')
    before = stats(n0)
    abort(n0, tx)
    n1.cmd('WAIT_INSTALL_GATE')
    check(n1.cmd(f"QUERY_STATUS 0 {tx['local']}") == 'FOUND ABORTED 0' and
          stats(n0)['abort_wal_waits'] == before['abort_wal_waits'],
          'remote observer and caller see the abort with Release still outstanding')
    n1.cmd('RELEASE_INSTALL_GATE')
    n0.cmd('DRAIN_RELEASES')
    if a.mode == 4:
        tx = begin(n0)
        check(write(n0, tx, T, key0, initial[0] + 1) == 'OK' and
              write(n0, tx, T, key1, initial[1] - 1) == 'OK', 'mixed abort owns both rows')
        n0.cmd('HOLD_INSTALL release')
        rid = int(n0.cmd(f"ABORT_ASYNC {tx['handle']}").split()[1])
        n0.cmd('WAIT_INSTALL_GATE')
        successor = begin(n1, 'lazy')
        check(write(n1, successor, T, key0, initial[0] + 2) == 'OK',
              'successor takes the restored row while the old home Release is paused')
        n0.cmd('RELEASE_INSTALL_GATE')
        check(n0.cmd(f'RESULT {rid}') == 'OK 0', 'old Release completes with a newer owner')
        blocker = begin(n0, 'lazy')
        check(write(n0, blocker, T, key0, initial[0] + 3) in ('CONFLICT', 'ABORTING'),
              'delayed Release preserved the successor lock')
        abort(n0, blocker)
        abort(n1, successor)
        n0.cmd('DRAIN_RELEASES')
    if a.crash_recovery:
        empty = begin(n0)
        abort(n0, empty)
        tx = begin(n0)
        check(write(n0, tx, T, key0, initial[0] + 1) == 'OK' and
              write(n0, tx, T, key1, initial[1] - 1) == 'OK', 'write both rows before crash')
        if a.mode == 4:
            check(write(n0, tx, T, key0, initial[0] + 2) == 'OK', 'overwrite the home row before migration')
            n1.cmd(f'FETCH_X_MAIN {T} {key0}')
        n1.cmd('FLUSH')
        n0.cmd('PAUSE_FLUSH')
        n0.cmd('FLUSH')  # Includes the earlier empty abort and any MIX installs.
        before = stats(n0)
        n1.cmd('HOLD_INSTALL release')
        abort(n0, tx)
        n1.cmd('WAIT_INSTALL_GATE')
        if a.mode == 4:
            check(n1.cmd(f'LOCAL_X_ROW {T} {key0}') == f"LOCKED {tx['local'] << 8}",
                  'the migrated home row is still locked before losing the buffered abort')
        check(stats(n0)['persisted_lsn'] == before['persisted_lsn'] and
              n0.cmd(f"LOCAL_STATUS 0 {tx['local']}") == 'FOUND ABORTED 0',
              'abort returned before flush and remote unlock')
        nodes = crash_and_restart(nodes)
        n0, n1 = nodes[:2]
        check(n0.cmd(f"LOCAL_STATUS 0 {empty['local']}") == 'FOUND ABORTED 0' and
              n0.cmd(f"LOCAL_STATUS 0 {tx['local']}") == 'UNKNOWN',
              'only the flushed abort retains its exact outcome after restart')
        check([read_row(n0, T, key0), read_row(n1, T, key1)] == initial,
              'both pre-images survive loss of the buffered abort')
        probe = begin(n0)
        check(write(n0, probe, T, key0, initial[0]) == 'OK' and
              write(n0, probe, T, key1, initial[1]) == 'OK', 'both recovered locks are reusable')
        abort(n0, probe)
        n0.cmd('DRAIN_RELEASES')

    if a.mode == 2:
        index = OUT / 'run/storage_server/ycsb_user_table_index.txt'
        rows = [tuple(map(int, line.split())) for line in index.read_text().splitlines()]
        check(sorted(k for k, _, _ in rows) == list(range(2000)), 'every generated key occurs once')
        check(len({(page, slot) for _, page, slot in rows}) == len(rows), 'each key has a distinct slot')
        check(all(k % 2 == ((page - 1) // cfg["partition_size_per_table"]) % 2 for k, page, _ in rows),
              'every heap page belongs to the modulo key owner')
        for key in (0, 1, 2, 1998, 1999):
            check(read_row(n1, T, key) is not None, f'key lookup by modulo owner for {key}')
        for key in (2100, 2107):
            tx = begin(n0)
            check(read(n0, tx, T, key) is None, 'absent key read')
            check(write(n0, tx, T, key, 17) == 'OK' and commit(n0, tx) == 0,
                  'absent update releases its context without publishing a version')
        check(n0.cmd('DRAIN_RELEASES') == 'OK', 'missing-key writers drained before read-only accounting')

    if a.mode == 2:
        # Two locked rows on node 1, but only key 7 appears in its Prepare.
        untouched = current(n1, T, 9)
        original = read_row(n0, T, 7)
        tx = begin(n0)
        check(n0.cmd(f"LOCK_PAIR {tx['handle']} {T} 7 9") == 'OK', 'participant granted both remote locks')
        check(write(n0, tx, T, 7, original + 1) == 'OK' and
              write(n0, tx, T, 0, read_row(n1, T, 0) + 1) == 'OK' and commit(n0, tx) > 0,
              'key-only multi-writer Prepare changes one of two locked remote rows')
        n0.cmd('DRAIN_RELEASES')
        check(read_row(n0, T, 7) == original + 1 and current(n1, T, 9) == untouched,
              'lock-only key got no version or undo')
        probe = begin(n1)
        check(n1.cmd(f"LOCK_PAIR {probe['handle']} {T} 7 9") == 'OK', 'Release freed the entire remote lock set')
        abort(n1, probe)

    if a.crash_recovery:
        local_keys = [int(n0.cmd(f'KEY_ON_NODE {T} 0 {i}').split()[1]) for i in range(3)]
        check(len(set(local_keys)) == 3, 'three distinct rows on a single writer')
        for committed in [False, True]:
            values = [read_row(n0, T, key) for key in local_keys]
            tx = begin(n0)
            check(read(n0, tx, T, key1) is not None, 'read-only remote participant')
            for key, value in zip(local_keys, values):
                check(write(n0, tx, T, key, value + 1) == 'OK', 'local write before crash')
            if committed:
                expected_cts = commit(n0, tx)
                check(expected_cts > tx['snapshot'], 'client received the local commit CTS')
            else:
                n0.cmd('HOLD_INSTALL tso_reserved')
                rid = commit_async(n0, tx)
                n0.cmd('WAIT_INSTALL_GATE')
                n0.cmd('FLUSH')  # All three installs survive, but no stamped commit exists.
                check(n0.cmd(f'TRY_RESULT {rid}') == 'PENDING', 'unlogged local commit has no client reply')
                expected_cts = 0
            if a.mode == 2:
                check(all(n0.cmd(f'DURABLE_UNDO {T} {key}') == f'DELTA {value}'
                          for key, value in zip(local_keys, values)),
                      f'local installs have valid delta undo before crash (committed={committed})')
            nodes = crash_and_restart(nodes)
            n0, n1 = nodes[:2]
            expected = [v + 1 for v in values] if committed else values
            check([read_row(n1, T, key) for key in local_keys] == expected,
                  f'local recovery restores all three row values (committed={committed})')
            check(n0.cmd(f"TIT 0 {tx['local']}") == f'OK {expected_cts}',
                  f'local recovery restores the exact outcome and CTS (committed={committed})')
            if a.mode == 2 and committed:
                check(all(n0.cmd(f'DURABLE_UNDO {T} {key}') == f'DELTA {value}'
                          for key, value in zip(local_keys, values)),
                      'committed delta undo still matches all three successors after restart')
                reader = begin(n1)
                writer = begin(n0)
                key = local_keys[0]
                check(write(n0, writer, T, key, expected[0] + 1) == 'OK' and
                      commit(n0, writer) > reader['snapshot'], 'overwrite a recovered version')
                check(read(n1, reader, T, key) == expected[0] and
                      read_row(n1, T, key) == expected[0] + 1,
                      'post-restart snapshot reconstructs the committed pre-crash version')
                abort(n1, reader)
        for cut in ['one_vote', 'all_votes', 'decided']:
            values = [read_row(n0, T, key0), read_row(n1, T, key1)]
            tx = begin(n0)
            check(write(n0, tx, T, key0, values[0] - 7) == 'OK' and
                  write(n0, tx, T, key1, values[1] + 7) == 'OK', f'{cut} transfer')
            if cut == 'one_vote':
                n1.cmd('HOLD_INSTALL commit')
                n0.cmd('HOLD_INSTALL prepare')
            else:
                n0.cmd(f'HOLD_INSTALL {cut}')
            rid = commit_async(n0, tx)
            check(n0.cmd('WAIT_INSTALL_GATE') == 'OK', f'{cut} reached')
            if cut == 'one_vote':
                n1.cmd('WAIT_INSTALL_GATE')
                n1.cmd('FLUSH')  # persist its provisional row without a YES
                contender = begin(n1, '2pc' if a.mode == 4 else None)
                check(write(n1, contender, T, key0, values[0] + 1) in ('CONFLICT', 'ABORTING'),
                      'first durable YES still excludes a second writer while the other vote is missing')
                abort(n1, contender)
            reserved = begin(n1)['snapshot']
            check(n1.cmd(f'DURABLE_UNDO {T} {key1}') == f'DELTA {values[1]}',
                  f'{cut}: remote prepare installed a valid delta')
            check(n0.cmd(f'TRY_RESULT {rid}') == 'PENDING', f'{cut} before client reply')
            nodes = crash_and_restart(nodes)
            n0, n1 = nodes[:2]
            won = cut == 'decided' or (cut == 'all_votes' and a.variant != '2pc')
            expected = [values[0] - 7, values[1] + 7] if won else values
            check([read_row(n0, T, key0), read_row(n1, T, key1)] == expected,
                  f'{cut} restart recovered both balances')
            check(n0.cmd(f"TIT 0 {tx['local']}") == f"OK {reserved if won else 0}",
                  f'{cut} restart recovered the decision and exact CTS')
            # Reuse both recovered rows; verify locks, undo pages and ID allocation.
            retry = begin(n0)
            check(retry['local'] > tx['local'] and write(n0, retry, T, key0, expected[0] + 1) == 'OK' and
                  write(n0, retry, T, key1, expected[1] - 1) == 'OK', f'{cut} recovered writer locks')
            check(commit(n0, retry) > retry['snapshot'], f'{cut} post-recovery commit')

    branch = '2pc' if a.mode == 4 else None
    if a.crash_recovery:
        remote_keys = [int(n1.cmd(f'KEY_ON_NODE {T} 1 {i}').split()[1]) for i in range(3)]
        for gate, decided in [('install', False), ('remote_decision_durable', True)]:
            values = [read_row(n1, T, key) for key in remote_keys]
            # Local IDs can collide across homes, including in the very same WAL stream.
            tx, other = begin(n0, branch), begin(n1, branch)
            while tx['local'] < other['local']:
                abort(n0, tx)
                tx = begin(n0, branch)
            while other['local'] < tx['local']:
                abort(n1, other)
                other = begin(n1, branch)
            check(tx['local'] == other['local'], 'same writer WAL, distinct homes, identical local ID')
            check(write(n1, other, T, remote_keys[2], values[2] + 3) == 'OK', 'local namesake write')
            other_cts = commit(n1, other)
            for key, value in zip(remote_keys[:2], values):
                check(write(n0, tx, T, key, value + 2) == 'OK', 'remote single writer updates both rows')
            n1.cmd(f'HOLD_INSTALL {gate}')
            rid = commit_async(n0, tx)
            n1.cmd('WAIT_INSTALL_GATE')
            if not decided:
                n1.cmd('FLUSH')  # Persist both row installs without their decision.
            reserved = begin(n1)['snapshot']
            check(all(n1.cmd(f'DURABLE_UNDO {T} {key}') == f'DELTA {value}'
                      for key, value in zip(remote_keys[:2], values)),
                  f'{gate}: remote single writer installed valid deltas')
            check(reserved > other_cts and n0.cmd(f'TRY_RESULT {rid}') == 'PENDING',
                  f'{gate}: CTS reserved, no client acknowledgment')
            nodes = crash_and_restart(nodes)
            n0, n1 = nodes[:2]
            expected = [v + 2 if decided else v for v in values[:2]] + [values[2] + 3]
            check([read_row(n0, T, key) for key in remote_keys] == expected,
                  f'{gate}: both remote rows and the independent local row recovered')
            check(n0.cmd(f"TIT 0 {tx['local']}") == f'OK {reserved if decided else 0}' and
                  n1.cmd(f"TIT 1 {other['local']}") == f'OK {other_cts}',
                  f'{gate}: independent outcomes and exact timestamps after restart')
        n0.cmd('DRAIN_RELEASES')
        value = read_row(n1, T, key1)
        tx = begin(n0, branch)
        check(write(n0, tx, T, key1, value + 1) == 'OK', 'remote update before delayed Release')
        n1.cmd('HOLD_INSTALL release')
        cts = commit(n0, tx)
        n1.cmd('WAIT_INSTALL_GATE')
        nodes = crash_and_restart(nodes)
        n0, n1 = nodes[:2]
        check(n0.cmd(f"TIT 0 {tx['local']}") == f'OK {cts}' and read_row(n1, T, key1) == value + 1,
              'client-acknowledged transaction survives cluster crash before remote Release')
        tx = begin(n0, branch)
        check(write(n0, tx, T, key1, value + 2) == 'OK' and commit(n0, tx) > cts,
              'recovered row can be written after losing the outstanding Release')
        n0.cmd('DRAIN_RELEASES')

    if a.mode == 4:
        # Route adjacent ranks using the production policy, including after restart.
        k = cfg['hot_key_top_n']
        y, hot_page = map(int, n0.cmd(f'ZIPF_ROW {T} 1 {k-1}').split()[1:])
        x, cold_page = map(int, n0.cmd(f'ZIPF_ROW {T} 1 {k}').split()[1:])
        check(hot_page == cold_page and x != y and n0.cmd(f'OWNER {T} {x}') == 'OK 1',
              f'remote page {hot_page} has hot key {y} and cold key {x} across the Zipf cutoff')
        # A cold home grant and a delegated hot grant can migrate on the very
        # same page. Only the latter requires explicit Release on abort.
        for delegated in (False, True):
            vx, vy = read_row(n1, T, x), read_row(n1, T, y)
            local = read_row(n0, T, key0)
            reader = begin(n1, 'lazy')
            tx = begin(n0, None)
            check(write(n0, tx, T, x, vx + 1) == 'OK' and
                  write(n0, tx, T, x, vx + 2) == 'OK' and
                  write(n0, tx, T, key0, local + 1) == 'OK', 'install repeated and resident MIX writes')
            if delegated:
                check(write(n0, tx, T, y, vy + 1) == 'OK', 'delegate the adjacent hot row')
            n1.cmd(f'FETCH_X_MAIN {T} {x}')
            holder = f"LOCKED {tx['local'] << 8}"
            check(n1.cmd(f'LOCAL_X_ROW {T} {x}') == holder and
                  n0.cmd(f'LOCAL_X_ROW {T} {key0}') == holder, 'split the two home grants across nodes')
            fetches = n0.cmd('MAIN_X_COUNT')
            abort(n0, tx)
            n0.cmd('DRAIN_RELEASES')
            check(n0.cmd('MAIN_X_COUNT') == fetches and n0.cmd(f'LOCAL_X_ROW {T} {key0}') == 'FREE'
                  and current(n0, T, key0)['value'] == local, 'abort restored the resident row without demand X')
            check(n1.cmd(f'LOCAL_X_ROW {T} {x}') == holder and n1.cmd(f'LOCAL_X_ROW {T} {y}') == 'FREE',
                  'aborted home lock stays on the migrated page and any delegated lock is released')
            check(current(n1, T, x)['value'] == vx + 2 and read(n1, reader, T, x) == vx
                  and read_row(n1, T, x) == vx and read_row(n1, T, y) == vy,
                  'old and fresh readers skip both aborted versions')
            abort(n1, reader)
            helper_node = n0 if delegated else n1
            helper = begin(helper_node, '2pc' if delegated else 'lazy')
            check(write(helper_node, helper, T, x, vx + 3) == 'OK', 'successor resolves the migrated home lock')
            abort(helper_node, helper)
            helper_node.cmd('DRAIN_RELEASES')
            check(current(n1, T, x)['value'] == vx, 'successor preserved the first pre-image')
        if a.crash_recovery:
            vx, vy = read_row(n0, T, x), read_row(n0, T, y)
            tx = begin(n0, None)
            check(write(n0, tx, T, x, vx + 2) == 'OK' and write(n0, tx, T, y, vy + 3) == 'OK',
                  'mixed crash probe installed x at A and delegated y to B')
            n0.cmd('HOLD_INSTALL decided')
            n1.cmd('HOLD_INSTALL release')
            pending = commit_async(n0, tx)
            n0.cmd('WAIT_INSTALL_GATE')
            n1.cmd(f'FETCH_X_MAIN {T} {x}')  # A must leave the physical lazy lock behind.
            n0.cmd('RELEASE_INSTALL_GATE')
            n1.cmd('WAIT_INSTALL_GATE')
            reply = n0.cmd(f'RESULT {pending}')
            check(reply.startswith('OK '), 'mixed commit acknowledged before remote Release')
            cts = int(reply.split()[1])
            for key in (x, y):
                n1.cmd(f'FETCH_X_MAIN {T} {key}')
                check(n1.cmd(f'LOCAL_X_ROW {T} {key}') == f"LOCKED {tx['local'] << 8}",
                      f'row {key} still carries its original holder at the crash boundary')
            nodes = crash_and_restart(nodes)
            n0, n1 = nodes[:2]
            check(n0.cmd(f"TIT 0 {tx['local']}") == f'OK {cts}' and
                  (read_row(n1, T, x), read_row(n1, T, y)) == (vx + 2, vy + 3),
                  'mixed commit recovers both values and the exact global CTS')
            for key in (x, y):
                n1.cmd(f'FETCH_X_MAIN {T} {key}')
                check(n1.cmd(f'LOCAL_X_ROW {T} {key}') == 'FREE', f'recovery cleared lock on row {key}')
            retry = begin(n0, None)
            check(write(n0, retry, T, x, vx + 4) == 'OK' and write(n0, retry, T, y, vy + 5) == 'OK'
                  and commit(n0, retry) > cts, 'both recovered rows admit a new mixed transaction')
            n0.cmd('DRAIN_RELEASES')
        vx, vy = read_row(n1, T, x), read_row(n1, T, y)
        tx = begin(n0, None)
        check(write(n0, tx, T, x, vx + 1) == 'OK' and commit(n0, tx) > 0 and
              current(n1, T, x)['previous_writer'] == 0, 'cold remote row installs at A under the Zipf policy')
        old = begin(n1)
        tx = begin(n0, None)
        check(n0.cmd(f"PRIVATE_WRITE {tx['handle']} {T} {x} {vx + 2}") == 'OK' and
              n0.cmd(f"MIX_KEY_COUNTS {tx['handle']}") == 'OK 1 0',
              'first write to remote cold row used lazy')
        check(write(n0, tx, T, y, vy + 1) == 'OK' and
              n0.cmd(f"MIX_KEY_COUNTS {tx['handle']}") == 'OK 1 1',
              'second write in the same transaction fetched the remote hot row via 2PC')
        n0.cmd('HOLD_INSTALL decided')
        n1.cmd('HOLD_INSTALL release')
        try:
            pending = commit_async(n0, tx)
            n0.cmd('WAIT_INSTALL_GATE')
            n1.cmd(f'FETCH_X_MAIN {T} {x}')
            n0.cmd('RELEASE_INSTALL_GATE')
            n1.cmd('WAIT_INSTALL_GATE')
            cts = int(n0.cmd(f'RESULT {pending}').split()[1])
            check(n1.cmd(f'LOCAL_X_ROW {T} {x}') == f"LOCKED {tx['local'] << 8}",
                  'local lazy lock remains on the migrated page after TIT publication')
            check(read(n1, old, T, x) == vx + 1 and read(n1, old, T, y) == vy,
                  'old reader sees both pre-images during Release')
            reader = begin(n1)
            check(reader['snapshot'] >= cts and read(n1, reader, T, x) == vx + 2 and
                  read(n1, reader, T, y) == vy + 1, 'new snapshot sees both installs before remote unlock')
            commit(n1, reader)
            local = begin(n0, f'key {T} {x}')
            check(write(n0, local, T, x, vx + 3) == 'OK',
                  'a remote fetch can resolve the previous lazy lock on x through TIT')
            abort(n0, local)
            remote = begin(n0, f'key {T} {y}')
            check(write(n0, remote, T, y, vy + 2) in ('ABORTING', 'CONFLICT'),
                  'B keeps the explicit y lock until its Release')
            abort(n0, remote)
            # 等待语义删除后，被 FORCE 到 lazy 的写者也只能立即失败，而不是在 B 排队。
            blocked = begin(n0, 'lazy')
            check(write(n0, blocked, T, y, vy + 2) == 'ABORTING',
                  'lazy writer fails fast while B holds the explicit y lock')
            abort(n0, blocked)
        finally:
            n1.cmd('RELEASE_INSTALL_GATE')
        n0.cmd('DRAIN_RELEASES')
        commit(n1, old)
        check(current(n1, T, x)['previous_writer'] == 0 and current(n1, T, y)['previous_writer'] == 1,
              'same transaction installed the cold row at A and the hot row at B')
        retry = begin(n0, None)
        check(write(n0, retry, T, y, vy + 2) == 'OK', 'remote successor can acquire y after Release')
        abort(n0, retry)
        for changed in (x, y):
            before = current(n1, T, changed)['value']
            other = y if changed == x else x
            prior_stamp = n1.cmd(f'ROW_CTS {T} {other}')
            tx = begin(n0, f'key {T} {y}')
            check(n0.cmd(f"LOCK_PAIR {tx['handle']} {T} {other} {changed}") == 'OK' and
                  write(n0, tx, T, changed, before + 1) == 'OK' and commit(n0, tx) > 0,
                  'one writer commits with an unchanged lock on the other node')
            n0.cmd('DRAIN_RELEASES')
            check(n1.cmd(f'ROW_CTS {T} {other}') == prior_stamp, 'lock-only row retains its version timestamp')

    if a.nodes == 3:
        n2 = nodes[2]
        z = int(n2.cmd(f'KEY_ON_NODE {T} 2').split()[1])
        before = [stats(node)['prepared_contexts'] for node in nodes]
        vy, vz = read_row(n0, T, key1), read_row(n0, T, z)
        tx = begin(n0, '2pc')
        check(write(n0, tx, T, key1, vy + 1) == 'OK' and write(n0, tx, T, z, vz + 2) == 'OK',
              'coordinator delegates both writes to B and C')
        n1.cmd('HOLD_INSTALL release')
        n2.cmd('HOLD_INSTALL release')
        try:
            cts = commit(n0, tx)
            for peer, key in ((n1, key1), (n2, z)):
                peer.cmd('WAIT_INSTALL_GATE')
                peer.cmd(f'FETCH_X_MAIN {T} {key}')
                check(peer.cmd(f'LOCAL_X_ROW {T} {key}') == f"LOCKED {tx['local'] << 8}",
                      'both remote Releases are in flight and their row locks still belong to T')
            check([stats(node)['prepared_contexts'] for node in nodes] == [before[0], before[1]+1, before[2]+1],
                  'only B and C cast Prepare votes')
            check(n0.cmd(f"TIT 0 {tx['local']}") == f'OK {cts}' and
                  (read_row(n0, T, key1), read_row(n0, T, z)) == (vy+1, vz+2),
                  'remote-only writers share one published decision before Release')
        finally:
            n1.cmd('RELEASE_INSTALL_GATE')
            n2.cmd('RELEASE_INSTALL_GATE')
        n0.cmd('DRAIN_RELEASES')
        for peer, key in ((n1, key1), (n2, z)):
            peer.cmd(f'FETCH_X_MAIN {T} {key}')
            check(peer.cmd(f'LOCAL_X_ROW {T} {key}') == 'FREE', 'remote-only explicit Release cleared the lock')

    # The read is stateless until a write is actually requested on this peer.
    prior_finishes = stats(n1)['finished_participants']
    reader = begin(n0, branch)
    value = read(n0, reader, T, key1)
    check(n1.cmd(f"LOCAL_STATUS 0 {reader['local']}") == 'UNKNOWN', 'remote read leaves no registration')
    writer = begin(n1, branch)
    check(write(n1, writer, T, key1, value + 1) == 'OK' and commit(n1, writer) > reader['snapshot'],
          'concurrent writer changes the row after the remote snapshot')
    check(read(n0, reader, T, key1) == value and commit(n0, reader) == 0,
          'second stateless read uses the original snapshot and follows undo')
    n0.cmd('DRAIN_RELEASES')
    check(stats(n1)['finished_participants'] == prior_finishes, 'pure read sent no remote Release')

    tx = begin(n0, branch)
    check(read(n0, tx, T, key1) == value + 1, 'read before first remote write')
    check(write(n0, tx, T, key1, value + 2) == 'OK' and
          n1.cmd(f"LOCAL_STATUS 0 {tx['local']}") == 'FOUND ACTIVE 0', 'first remote write registers the reader')
    check(commit(n0, tx) > tx['snapshot'] and read_row(n1, T, key1) == value + 2,
          'promoted remote writer publishes its update')
    n0.cmd('DRAIN_RELEASES')

    locks = begin(n0, branch)
    check(write(n0, locks, T, key1, value + 2) == 'OK', 'remote write takes a lock without changing the row')
    before_finish = stats(n1)['finished_participants']
    n1.cmd('HOLD_INSTALL release')
    result_id = commit_async(n0, locks)
    n1.cmd('WAIT_INSTALL_GATE')
    try:
        deadline = time.monotonic() + 5
        while n0.cmd(f'TRY_RESULT {result_id}') == 'PENDING':
            assert time.monotonic() < deadline, 'client waited for the remote Release'
        check(n0.cmd(f'RESULT {result_id}') == 'OK 0', 'lock-only client gets success while Release is held')
        # Send through the remote RPC path in MIX so the conflict is returned
        # synchronously while the participant still holds the row lock.
        contender_node = n0 if a.mode == 4 else n1
        contender = begin(contender_node, branch)
        attempt = write(contender_node, contender, T, key1, value + 3)
        check(attempt in ('CONFLICT', 'ABORTING'), 'remote lock protects the row until explicit Release')
        abort(contender_node, contender)
    finally:
        n1.cmd('RELEASE_INSTALL_GATE')
    n0.cmd('DRAIN_RELEASES')
    check(stats(n1)['finished_participants'] >= before_finish + 1, 'unchanged writer finished')
    successor = begin(n1, branch)
    check(write(n1, successor, T, key1, value + 3) == 'OK', 'successor acquires the released row')
    check(commit(n1, successor) > 0 and read_row(n1, T, key1) == value + 3,
          'successor keeps its lock and commits after the previous Release')

    # 1. Read-only: no position, no undo page, fixed snapshot.
    before = stats(n1)
    r = begin(n1)
    check(read(n1, r, T, key0) is not None, 'read-only sees initialized data')
    check(commit(n1, r) == 0, 'read-only commit allocates no position')
    after = stats(n1)
    check(after['tso_snapshots'] == before['tso_snapshots'] + 1, 'Begin takes one timestamp on the home node')
    check(after['tso_commits'] == before['tso_commits'], 'read-only commit does not reserve')
    check(after['undo_pages'] == before['undo_pages'], 'read-only transaction allocates no undo page')

    # 2. Single local writer on node 0.
    base = read_row(n0, T, key0)
    before_first = begin(n1)
    tx = begin(n0); check(write(n0, tx, T, key0, base - 10) == 'OK', 'local single-writer write')
    before_local = stats(n0)
    cts1 = commit(n0, tx); check(cts1 > 0, 'single local writer publishes a position')
    check_commit_wait(n0, before_local, 'local install and stamped commit')
    check(read_row(n1, T, key0) == base - 10, 'new snapshot sees the local single-writer commit')
    check(before_first['snapshot'] < cts1, 'old snapshot precedes the commit')
    after_first = begin(n1)

    # 3. Single remote writer: home n1, participant n0.
    n0.cmd('DRAIN_RELEASES')
    tx = begin(n1)
    grant_fetches = int(n0.cmd('MAIN_X_COUNT'))
    check(write(n1, tx, T, key0, base - 20) == 'OK', 'remote single-writer write')
    check(int(n0.cmd('MAIN_X_COUNT')) == grant_fetches + 1,
          'remote execution takes the row lock and copies the pre-image in one main-page FetchX')
    second_key = int(n1.cmd(f'KEY_ON_NODE {T} 0 1').split()[1])
    second_value = read_row(n0, T, second_key) + 1
    check(write(n1, tx, T, second_key, second_value) == 'OK', 'second update on the same remote writer')
    n0.cmd('DRAIN_RELEASES')
    before_remote, before_home = stats(n0), stats(n1)
    install_fetches = int(n0.cmd('MAIN_X_COUNT'))
    # Flush both installed rows before the participant enters its WAL wait.
    n0.cmd('HOLD_INSTALL install')
    rid = commit_async(n1, tx)
    n0.cmd('WAIT_INSTALL_GATE')
    check(int(n0.cmd('MAIN_X_COUNT')) == install_fetches + 2,
          'remote single writer installs two rows with one main-page FetchX per row')
    n0.cmd('FLUSH')
    n0.cmd('RELEASE_INSTALL_GATE')
    reply = n1.cmd(f'RESULT {rid}')
    check(reply.startswith('OK '), 'remote writer commit completed')
    cts2 = int(reply.split()[1])
    check(cts2 == cts1 + 1, 'one global position for one writer')
    check_commit_wait(n0, before_remote, 'remote writer flushes its stamped decision after both installs')
    after_home = stats(n1)
    check(all(after_home[k] == before_home[k] for k in ('commit_wal_waits', 'commit_wal_samples')),
          'home performs zero commit WAL waits for its remote single writer')
    check(read_row(n1, T, second_key) == second_value, 'second remote update committed')
    check(read_row(n1, T, key0) == base - 20, 'new snapshot sees the remote single-writer commit')
    seen_old = read(n1, before_first, T, key0)
    check(seen_old == base, f'pre-first-commit snapshot keeps the old value (got {seen_old}, expected {base}; snap={before_first["snapshot"]}, cts1={cts1}, cts2={cts2})')
    check(read(n1, after_first, T, key0) == base - 10, 'post-first snapshot keeps its version')
    abort(n1, after_first)
    row = current(n0, T, key0)
    check(row['creator_home'] == 1, 'row creator is the remote home transaction')
    check(row['previous_writer'] == 0, 'the actual writer node manages the undo subsegment')
    check(row['value'] == base - 20, 'current row holds the installed value')

    # 3b. Self-read prefers the transaction's own private write set.
    tx = begin(n0)
    check(write(n0, tx, T, key0, base - 30) == 'OK', 'private write for self-read')
    check(read(n0, tx, T, key0) == base - 30, 'self-read sees the private write')
    abort(n0, tx)
    check(read_row(n0, T, key0) == base - 20, 'aborted private-only write is discarded')

    # 4. Multi-writer transfer: one transaction writes rows on both nodes.
    va = read_row(n1, T, key0)
    vb = read_row(n1, T, key1)
    tx = begin(n0)
    check(read(n0, tx, T, key0) == va and read(n0, tx, T, key1) == vb, 'transfer reads both balances')
    check(write(n0, tx, T, key0, va - 10) == 'OK', 'transfer debits node 0 row')
    check(write(n0, tx, T, key1, vb + 10) == 'OK', 'transfer credits node 1 row')
    before = stats(n0)
    cts3 = commit(n0, tx)
    after = stats(n0)
    check(after['tso_commits'] == before['tso_commits'] + 1 and after['tso_commit_ns'] > before['tso_commit_ns'],
          'one timed commit timestamp request for both participants')
    check(read_row(n0, T, key0) == va - 10 and read_row(n1, T, key1) == vb + 10,
          'new snapshot sees the complete transfer')
    check(read(n1, before_first, T, key0) == base, 'old snapshot still reads the transfer pre-image')
    abort(n1, before_first)
    check(current(n0, T, key0)['previous_writer'] == 0 and current(n1, T, key1)['previous_writer'] == 1,
          'each participant owns its undo subsegment')
    va, vb = va - 10, vb + 10

    # 5. Pause before the last durable vote. Old snapshots must keep both pre-images.
    held_old = begin(n1)
    n1.cmd('HOLD_INSTALL commit')
    tx = begin(n0)
    check(write(n0, tx, T, key0, va - 5) == 'OK', 'gated transfer debits')
    check(write(n0, tx, T, key1, vb + 5) == 'OK', 'gated transfer credits')
    n0.cmd('DRAIN_RELEASES')
    n1.cmd('DRAIN_RELEASES')
    prepare_fetches = int(n1.cmd('MAIN_X_COUNT'))
    rid = commit_async(n0, tx)
    check(n1.cmd('WAIT_INSTALL_GATE') == 'OK', 'participant installed and is paused before ACK')
    check(int(n1.cmd('MAIN_X_COUNT')) == prepare_fetches + 1,
          'multi-writer Prepare installs the remote row with one main-page FetchX')
    check(held_old['snapshot'] == cts3, 'snapshot predates the reservation')
    check(read(n1, held_old, T, key0) == va, 'installed row is invisible at the old snapshot (debit)')
    check(read(n1, held_old, T, key1) == vb, 'installed row is invisible at the old snapshot (credit)')
    # A later writer must not pass the unpublished transaction on either row.
    contender = begin(n1, '2pc' if a.mode == 4 else None)
    check(write(n1, contender, T, key0, 1) != 'OK', 'a later writer cannot pass the unpublished row lock')
    abort(n1, contender)
    check(read(n1, held_old, T, key0) == va, 'failed contender did not overwrite the row')
    n1.cmd('RELEASE_INSTALL_GATE')
    reply = n0.cmd(f'RESULT {rid}')
    check(reply.startswith('OK '), 'commit succeeds after the participant ACK is released')
    cts4 = int(reply.split()[1]); check(cts4 == cts3 + 1, 'commit gets one timestamp')
    check(read_row(n0, T, key0) == va - 5 and read_row(n1, T, key1) == vb + 5,
          'only the complete transfer becomes visible')
    check(read(n1, held_old, T, key0) == va, 'pre-commit snapshot remains fixed')
    abort(n1, held_old)
    va, vb = va - 5, vb + 5

    # 6. Abort before commit: both participants stay at the pre-image and locks drain.
    before = stats(n0)
    tx = begin(n0)
    check(write(n0, tx, T, key0, 1) == 'OK' and write(n0, tx, T, key1, 2) == 'OK', 'aborted transfer writes')
    abort(n0, tx)
    after = stats(n0)
    check(after['tso_commits'] == before['tso_commits'], 'abort reserves no position')
    check(read_row(n0, T, key0) == va and read_row(n1, T, key1) == vb, 'abort leaves both rows unchanged')
    tx = begin(n0); check(write(n0, tx, T, key0, va) == 'OK', 'locks were released by the abort')
    abort(n0, tx)

    # 7. Snapshot write conflict: a newer committed version is never overwritten.
    stale = begin(n1)
    tx = begin(n0); check(write(n0, tx, T, key0, va + 100) == 'OK', 'newer commit for conflict test')
    before_wal = commit(n0, tx)
    check(write(n1, stale, T, key0, 7) == 'CONFLICT', 'writer with a stale snapshot aborts with conflict')
    abort(n1, stale)
    check(read_row(n0, T, key0) == va + 100, 'stale writer did not overwrite the newer version')
    va += 100

    # 8. Durable Prepare condition: a paused participant flusher keeps the commit incomplete.
    probe = begin(n1)
    n1.cmd('PAUSE_FLUSH')
    tx = begin(n0)
    check(write(n0, tx, T, key0, va - 1) == 'OK' and write(n0, tx, T, key1, vb + 1) == 'OK',
          'WAL-held transfer writes')
    rid = commit_async(n0, tx)
    check(probe['snapshot'] == before_wal, 'older snapshot predates this commit')
    check(read(n1, probe, T, key0) == va, 'unpublished WAL-held commit is invisible')
    check(n0.cmd(f'TRY_RESULT {rid}') == 'PENDING', 'commit is not complete while a prepare flush is paused')
    n1.cmd('FLUSH')
    n1.cmd('RESUME_FLUSH')
    abort(n1, probe)
    reply = n0.cmd(f'RESULT {rid}')
    check(reply.startswith('OK '), 'commit completes after the participant WAL is durable')
    cts5 = int(reply.split()[1]); check(cts5 == before_wal + 1, 'WAL-held commit gets the next position')
    check(read_row(n0, T, key0) == va - 1 and read_row(n1, T, key1) == vb + 1,
          'WAL-held commit becomes visible as a whole')
    va, vb = va - 1, vb + 1

    # C precedes either install. A reader must find the pending writer via the row lock.
    earlier = begin(n1)
    n0.cmd('HOLD_INSTALL tso_reserved')
    tx = begin(n0)
    check(write(n0, tx, T, key0, va - 3) == 'OK' and write(n0, tx, T, key1, vb + 3) == 'OK',
          'timestamp-gated transfer writes')
    rid = commit_async(n0, tx)
    check(n0.cmd('WAIT_INSTALL_GATE') == 'OK', 'home obtained C before sending either Prepare')
    between = begin(n1)
    check(between['snapshot'] == cts5 + 1, 'Begin includes reserved C while the commit WAL is pending')
    check(read(n1, earlier, T, key0) == va and read(n1, earlier, T, key1) == vb,
          'old snapshot still reads both pre-images after C allocation')
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending_read = pool.submit(read, n1, between, T, key1)
        try:
            deadline = time.monotonic() + 10
            while not stats(n0)['tit_waiters']:
                assert time.monotonic() < deadline, 'remote reader never reached the pending creator'
                time.sleep(0.01)
            check(not pending_read.done() and n0.cmd(f'TRY_RESULT {rid}') == 'PENDING',
                  'C alone cannot make a participant row visible')
        finally:
            n0.cmd('RELEASE_INSTALL_GATE')
        check(pending_read.result(timeout=30) == vb + 3, 'reader sees the new credit after commit WAL')
    reply = n0.cmd(f'RESULT {rid}')
    check(reply.startswith('OK '), 'home returns success after the decision WAL')
    cts6 = int(reply.split()[1]); check(cts6 == between['snapshot'], 'WAL carries the reserved timestamp')
    check(read(n1, between, T, key0) == va - 3, 'same snapshot sees the matching debit')
    abort(n1, earlier); abort(n1, between)
    va, vb = va - 3, vb + 3

    # 10. Evict both main and undo caches; the old snapshot still reconstructs history.
    hist = begin(n1); check(hist['snapshot'] == cts6, 'history reader holds cts6')
    tx = begin(n0)
    check(write(n0, tx, T, key0, va + 9) == 'OK' and write(n0, tx, T, key1, vb - 9) == 'OK',
          'post-history transfer writes')
    commit(n0, tx)
    n0.cmd('CLEAR_UNDO'); n1.cmd('CLEAR_UNDO')
    # For 2PC the page partition owner is fixed; evicting on the owner forces a
    # storage fetch for the history chain. Mix reuses Lazy page access, whose
    # main-page migration/eviction is covered by the P4 cluster test; here the
    # undo-cache eviction is what the cross-branch history read must survive.
    if a.mode == 2:
        n0.cmd(f'EVICT_MAIN {T} {key0}'); n1.cmd(f'EVICT_MAIN {T} {key1}')
    check(read(n1, hist, T, key0) == va and read(n1, hist, T, key1) == vb,
          'old snapshot reads both pre-images after main+undo eviction')
    check(read_row(n1, T, key0) == va + 9 and read_row(n1, T, key1) == vb - 9,
          'new snapshot reads the latest values after eviction')
    abort(n1, hist)

    # 11. A later transaction writes both rows: post-commit lock handoff works.
    tx = begin(n1)
    check(write(n1, tx, T, key0, va + 8) == 'OK' and write(n1, tx, T, key1, vb - 8) == 'OK',
          'post-commit writers acquire both rows')
    commit(n1, tx)
    check(read_row(n0, T, key0) == va + 8 and read_row(n1, T, key1) == vb - 8,
          'later writers see a complete transaction')

    # 12. Mix: exercise the forced Lazy and distributed 2PC branches in one mode.
    if a.mode == 4:
        check(int(n0.cmd(f'OWNER {T} {key0}').split()[1]) == 0, 'mix first key owner')
        tx = begin(n0, 'lazy')
        check(write(n0, tx, T, key0, va + 6) == 'OK', 'mix Lazy write installs during execution')
        fetches = int(n0.cmd('MAIN_X_COUNT'))
        check(write(n0, tx, T, key0, va + 7) == 'OK', 'mix Lazy overwrites its own provisional row')
        check(int(n0.cmd('MAIN_X_COUNT')) == fetches + 1, 'mix Lazy overwrite uses one main-page FetchX')
        lazy_cts = commit(n0, tx)
        check(lazy_cts > 0, 'mix Lazy commit publishes')
        check(read_row(n1, T, key0) == va + 7, 'mix new snapshot sees the Lazy commit')
        hist_mix = begin(n1); check(hist_mix['snapshot'] == lazy_cts, 'mix history reader starts after Lazy')
        tx = begin(n0, '2pc')
        check(write(n0, tx, T, key0, va + 6) == 'OK', 'mix forced 2PC single-writer write')
        commit(n0, tx)
        check(read(n1, hist_mix, T, key0) == va + 7, 'mix 2PC commit keeps the previous Lazy version for old snapshots')
        tx = begin(n0, '2pc')
        check(write(n0, tx, T, key0, va + 5) == 'OK' and write(n0, tx, T, key1, vb - 5) == 'OK',
              'mix forced 2PC multi-writer transfer writes')
        n0.cmd('HOLD_INSTALL decided')
        result_id = commit_async(n0, tx)
        n0.cmd('WAIT_INSTALL_GATE')
        n1.cmd(f'FETCH_X_MAIN {T} {key0}')
        holder = tx['local'] << 8
        check(n1.cmd(f'LOCAL_X_ROW {T} {key0}') == f'LOCKED {holder}', 'moved page carries the original lock')
        n0.cmd('RELEASE_INSTALL_GATE')
        check(n0.cmd(f'RESULT {result_id}').startswith('OK '), 'MIX holder committed')
        check(n1.cmd(f'LOCAL_X_ROW {T} {key0}') == f'LOCKED {holder}', 'commit left the migrated page and lock in place')
        n0.cmd('DRAIN_RELEASES')
        check(n1.cmd(f'LOCAL_X_ROW {T} {key1}') == 'FREE', 'participant cleaned its own exclusive page')
        successor = begin(n1, 'lazy')
        check(write(n1, successor, T, key0, va + 6) == 'OK', 'new writer resolves committed remote home')
        abort(n1, successor)
        check(read_row(n0, T, key0) == va + 5 and read_row(n1, T, key1) == vb - 5,
              'mix 2PC multi-writer transfer publishes as a whole')
        tx = begin(n1, 'lazy')
        check(read(n1, tx, T, key0) == va + 5, 'mix Lazy reads the 2PC-installed version')
        abort(n1, tx)

        # A committed lock-only transaction owns neither row version. Check both
        # local and deferred cleanup without changing the creator's timestamp.
        stamps = [n0.cmd(f'ROW_CTS {T} {key0}'), n1.cmd(f'ROW_CTS {T} {key1}')]
        check(int(stamps[1]) > 0, 'unchanged remote participant row has a committed timestamp')
        locks = begin(n0, '2pc')
        check(n0.cmd(f"LOCK_PAIR {locks['handle']} {T} {key0} {key1}") == 'OK', 'lock-only participant pair')
        n1.cmd(f'FETCH_X_MAIN {T} {key0}')
        check(commit(n0, locks) == 0, 'lock-only commit allocates no timestamp')
        check(n1.cmd(f'ROW_CTS {T} {key1}') == stamps[1], 'local cleanout preserves unchanged version timestamp')
        probe = begin(n1, 'lazy')
        check(n1.cmd(f"LOCK_PAIR {probe['handle']} {T} {key0} {key0}") == 'OK', 'next writer resolves the remote lock-only transaction')
        check(n1.cmd(f'ROW_CTS {T} {key0}') == stamps[0], 'deferred cleanout preserves unchanged version timestamp')
        abort(n1, probe)

        # Queue a real Lazy write from node 0 on a lock recorded at participant 1.
        holder_tx = begin(n0, '2pc')
        check(write(n0, holder_tx, T, key0, va + 4) == 'OK' and
              write(n0, holder_tx, T, key1, vb - 4) == 'OK', 'holder locked both partitions')
        n1.cmd('HOLD_INSTALL commit')
        result_id = commit_async(n0, holder_tx)
        n1.cmd('WAIT_INSTALL_GATE')
        # 参与者仍持有行锁时，lazy 写者立即失败；Release 之后新事务才能拿到这一行。
        blocked = begin(n0, 'lazy')
        check(write(n0, blocked, T, key1, vb - 3) == 'ABORTING',
              'lazy writer fails fast while participant 1 holds the row lock')
        abort(n0, blocked)
        n1.cmd('RELEASE_INSTALL_GATE')
        check(n0.cmd(f'RESULT {result_id}').startswith('OK '), 'holder committed')
        successor = begin(n0, 'lazy')
        check(write(n0, successor, T, key1, vb - 3) == 'OK', 'writer acquires the released row')
        check(commit(n0, successor) > 0 and read_row(n1, T, key1) == vb - 3,
              'successor committed its own update')

    # Reserve the remote single writer's CTS before its Commit RPC goes out.
    old_reader = begin(n1, branch)
    original = read(n1, old_reader, T, key1)
    tx = begin(n0, branch)
    check(write(n0, tx, T, key1, original + 1) == 'OK', 'remote update before reserving CTS')
    n0.cmd('HOLD_INSTALL tso_reserved')
    rid = commit_async(n0, tx)
    n0.cmd('WAIT_INSTALL_GATE')
    new_reader = begin(n1, branch)
    check(new_reader['snapshot'] > old_reader['snapshot'] and read(n1, old_reader, T, key1) == original,
          'old snapshot reads the pre-image before the remote writer receives Commit')
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(read, n1, new_reader, T, key1)
        try:
            deadline = time.monotonic() + 10
            while not stats(n0)['tit_waiters']:
                assert not pending.done() and time.monotonic() < deadline, 'reader failed to wait on pending CTS'
                time.sleep(0.01)
            check(not pending.done() and n0.cmd(f'TRY_RESULT {rid}') == 'PENDING',
                  'reader whose snapshot includes the CTS waits before the install')
        finally:
            n0.cmd('RELEASE_INSTALL_GATE')
        check(pending.result(timeout=30) == original + 1, 'waiting reader sees the remote durable update')
    check(n0.cmd(f'RESULT {rid}') == f"OK {new_reader['snapshot']}", 'remote commit returns the reserved CTS')
    abort(n1, old_reader); abort(n1, new_reader)

    # 13. Tombstone: old snapshot retains the pre-delete value, a newer snapshot
    # sees NotFound, and a visible tombstone stops history traversal.
    pre = begin(n1)
    pre_val = read(n1, pre, T, key1)
    check(pre_val is not None, 'tombstone pre-image is readable')
    tx = begin(n0, branch)
    check(delete(n0, tx, T, key1) == 'OK', '2PC tombstone write')
    tomb_cts = commit(n0, tx)
    check(tomb_cts > 0, 'tombstone commit publishes')
    check(read_row(n1, T, key1) is None, 'new snapshot sees the tombstone as not found')
    check(current(n1, T, key1)['deleted'] == 1, 'current row carries the deleted state')
    check(read(n1, pre, T, key1) == pre_val, 'old snapshot reads the pre-delete version')
    post = begin(n1)
    check(post['snapshot'] == tomb_cts, 'post-delete snapshot equals the tombstone commit timestamp')
    check(read(n1, post, T, key1) is None,
          'a visible tombstone returns not found instead of following to an older version')
    check(read(n1, post, T, key0) is not None, 'next probe in the same transaction clears NOTFOUND')
    abort(n1, pre); abort(n1, post)

    # 14. Long snapshot over ten commits: no GC means every old version stays
    # reachable even after both undo and main caches are cleared.
    long = begin(n1)
    long_val = read(n1, long, T, key0)
    check(long_val is not None, 'long snapshot starts on an existing value')
    last_cts = tomb_cts
    for i in range(10):
        tx = begin(n0)
        check(write(n0, tx, T, key0, long_val + i + 1) == 'OK', f'long-history write {i}')
        last_cts = commit(n0, tx)
        check(last_cts == tomb_cts + i + 1, f'long-history commit {i} gets the next position')
    check(read(n1, long, T, key0) == long_val, 'long snapshot still reads its fixed version')
    check(read_row(n1, T, key0) == long_val + 10, 'new snapshot reads the latest long-history value')
    n0.cmd('CLEAR_UNDO'); n1.cmd('CLEAR_UNDO')
    if a.mode == 2:
        n0.cmd(f'EVICT_MAIN {T} {key0}')
    check(read(n1, long, T, key0) == long_val,
          'long snapshot reconstructs ten versions after undo/main cache eviction')
    if a.mode == 2:
        check(n0.cmd(f'DURABLE_UNDO {T} {key0}') == f'DELTA {long_val + 9}',
              'local single-writer YCSB history uses delta undo after eviction')
    latest = begin(n1)
    check(latest['snapshot'] == last_cts, 'Begin after commit uses commit timestamp as its snapshot')
    check(read(n1, latest, T, key0) == long_val + 10,
          'commit timestamp == snapshot timestamp committed version is visible')
    abort(n1, latest); abort(n1, long)

    # 15. Repeated 2PC overwrites: one installed version, one pre-image undo;
    # an aborted repeated write leaves the row unchanged.
    tx = begin(n0, branch)
    check(write(n0, tx, T, key0, long_val + 20) == 'OK' and
          write(n0, tx, T, key0, long_val + 21) == 'OK', 'repeated 2PC overwrite')
    repeated_cts = commit(n0, tx)
    check(repeated_cts == last_cts + 1, 'repeated overwrite publishes once')
    check(read_row(n1, T, key0) == long_val + 21, 'repeated overwrite keeps the last value')
    check(current(n0, T, key0)['previous_writer'] == 0,
          'repeated overwrite has one actual-writer undo pre-image')
    tx = begin(n1, branch)
    check(write(n1, tx, T, key0, long_val + 30) == 'OK' and
          write(n1, tx, T, key0, long_val + 31) == 'OK', 'repeated aborted overwrite')
    abort(n1, tx)
    check(read_row(n0, T, key0) == long_val + 21,
          'aborted repeated write leaves the committed value')

    # A refused first lock can already have reserved undo at the home.
    holder = begin(n0, branch)
    check(write(n0, holder, T, key0, long_val + 40) == 'OK', 'local holder acquired first row')
    # Fetch both in one TxExe: the first fails at the home while the remote
    # participant grants the second (even a visible tombstone still takes a lock).
    pair_node = n1 if a.mode == 4 else n0
    pair = begin(pair_node, branch)
    check(pair_node.cmd(f"LOCK_PAIR {pair['handle']} {T} {key0} {key1}") == 'ABORT', 'mixed fetch result aborts')
    abort(pair_node, pair)
    remote_probe = begin(n1, branch)
    check(n1.cmd(f"LOCK_PAIR {remote_probe['handle']} {T} {key1} {key1}") == 'OK',
          'abort drained the concurrent remote grant, duplicate RID acquires once')
    abort(n1, remote_probe)
    with_holder = stats(n0)['admitted_reservations']
    for _ in range(3):
        contender_node = n1 if a.mode == 4 else n0
        contender = begin(contender_node, branch)
        check(write(contender_node, contender, T, key0, long_val + 41) in ('CONFLICT', 'ABORTING'),
              'first local lock attempt conflicts')
        abort(contender_node, contender)
        check(stats(n0)['admitted_reservations'] == with_holder, 'abort returns its first-write admission')
    abort(n0, holder)

    # 16. Controlled capacity: a new write transaction is refused once the
    # page budget is exhausted; an in-flight transaction keeps its reserved
    # page and can finish, and no old undo page is overwritten.
    # Force the next physical append to allocate the last budgeted page.
    n0.cmd('CLEAR_UNDO'); n1.cmd('CLEAR_UNDO')
    before0 = stats(n0); before1 = stats(n1)
    rejects_before = before0['capacity_rejects'] + before1['capacity_rejects']
    # Leave exactly one admission slot, then let the in-flight transaction take
    # it. This is the state a process started with a configured budget would be
    # in after its last admissible new writer.
    n0.cmd(f'UNDO_CAPACITY {max(1, before0["undo_pages"] + 1)}')
    n1.cmd(f'UNDO_CAPACITY {max(1, before1["undo_pages"] + 1)}')
    inflight = begin(n0, branch)
    check(write(n0, inflight, T, key0, long_val + 40) == 'OK', 'capacity in-flight write')
    after_inflight0 = stats(n0); after_inflight1 = stats(n1)
    pages_after_inflight = after_inflight0['undo_pages'] + after_inflight1['undo_pages']
    # WAIT_DETECT 删除后，冲突不再等待：容量探针必须写一行没有行锁的本地 key，
    # 否则会先撞上 inflight 的锁并返回 ABORTING，走不到 undo 容量拒绝。
    capacity_key = int(n1.cmd(f'KEY_ON_NODE {T} 0 1').split()[1])
    fresh = begin(n0, branch)
    rejected = write(n0, fresh, T, capacity_key, long_val + 41)
    check(rejected in ('FULL', 'CONFLICT', 'ABORTING'), f'new write rejected at capacity (got {rejected})')
    abort(n0, fresh)
    after_reject = stats(n0)
    after_reject1 = stats(n1)
    check(after_reject['capacity_rejects'] + after_reject1['capacity_rejects'] > rejects_before,
          'capacity rejection is counted')
    check(after_reject['undo_pages'] + after_reject1['undo_pages'] == pages_after_inflight,
          'rejected write allocates no undo page')
    check(read_row(n0, T, key0) == long_val + 21, 'rejected write never overwrites the row')
    check(write(n0, inflight, T, key0, long_val + 42) == 'OK',
          'in-flight transaction continues after capacity is reached')
    n0.cmd('UNDO_CAPACITY 0'); n1.cmd('UNDO_CAPACITY 0')
    check(commit(n0, inflight) > 0, 'in-flight transaction commits after capacity is reset')
    check(read_row(n0, T, key0) == long_val + 42, 'in-flight committed value is visible')

    if a.mode == 4:
        # Capacity is shared by the Lazy leg; an existing page may continue,
        # a fresh Lazy transaction is refused without allocating or overwriting.
        # Force the next physical append to allocate the last budgeted page.
        n0.cmd('CLEAR_UNDO'); n1.cmd('CLEAR_UNDO')
        before0 = stats(n0); before1 = stats(n1)
        rejects_before = before0['capacity_rejects'] + before1['capacity_rejects']
        n0.cmd(f'UNDO_CAPACITY {max(1, before0["undo_pages"] + 1)}')
        n1.cmd(f'UNDO_CAPACITY {max(1, before1["undo_pages"] + 1)}')
        inflight = begin(n0, 'lazy')
        check(write(n0, inflight, T, key0, long_val + 50) == 'OK', 'Lazy capacity in-flight write')
        after_inflight0 = stats(n0); after_inflight1 = stats(n1)
        pages_after_inflight = after_inflight0['undo_pages'] + after_inflight1['undo_pages']
        fresh = begin(n0, 'lazy')
        rejected = write(n0, fresh, T, capacity_key, long_val + 51)
        check(rejected in ('FULL', 'CONFLICT', 'ABORTING'), f'Lazy new write rejected at capacity (got {rejected})')
        abort(n0, fresh)
        after0 = stats(n0); after1 = stats(n1)
        check(after0['capacity_rejects'] + after1['capacity_rejects'] > rejects_before,
              'Lazy capacity rejection is counted')
        check(write(n0, inflight, T, key0, long_val + 52) == 'OK',
              'Lazy in-flight transaction continues at capacity')
        n0.cmd('UNDO_CAPACITY 0'); n1.cmd('UNDO_CAPACITY 0')
        check(commit(n0, inflight) > 0, 'Lazy in-flight transaction commits after capacity reset')
        check(read_row(n0, T, key0) == long_val + 52, 'Lazy in-flight committed value is visible')

    final0 = stats(n0); final1 = stats(n1)
    result['stats'] = {'n0': final0, 'n1': final1}
    check(final0['undo_pages'] > 0, 'committed writers allocated undo pages')
    check(final0['history_steps'] + final1['history_steps'] > 0,
          'history traversal steps were observed')
    check(final0['si_conflicts'] + final1['si_conflicts'] > 0,
          'SI conflict counter records the stale writer')
    check(final0['lock_conflicts'] > 0, 'lock conflict counter records the unpublished-row contender')
    check(final0['prepared_contexts'] > 0, 'prepared participant contexts are retained')
    check(final0['single_writes'] > 0, 'single-writer contexts are retained')
    check(final0['finished_participants'] > 0, 'finish-only drains are recorded')
    # Mode 2/2PC uses fixed page partitions, so the undo writer is the page
    # owner and the visibility fetch is local; cross-node undo fetch/migration
    # is covered by the P4 Lazy cluster test.
    if a.undo_pages == 1:
        check(final0['undo_evictions'] > 0, 'one-frame undo pool forces evictions')

    for node in nodes: node.cmd('DRAIN_RELEASES')
    with ThreadPoolExecutor(max_workers=a.nodes) as pool:
        replies = list(pool.map(lambda node: node.try_cmd('SHUTDOWN'), nodes))
    check(all(reply == 'OK' for reply in replies), 'all compute nodes shut down cleanly')
    for node in nodes: node.close()
    for name in children:
        code = children[name].wait(timeout=60)
        result[name + '_exit'] = code
        check(code == 0, f'{name} process exit 0 (got {code})')
    result['passed'] = True
except BaseException as error:
    import traceback
    result['error'] = traceback.format_exc()
    raise
finally:
    for child in children.values():
        if child.poll() is None:
            try: os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError: pass
            try: child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try: os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError: pass
                child.wait()
    result['exits'] = {name: child.returncode for name, child in children.items()}
    (OUT / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
    for f in files: f.close()
    print(json.dumps(result, indent=2), flush=True)
