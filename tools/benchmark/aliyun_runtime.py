"""Run a fresh database per case on the benchmark host's workspace disk."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, ExitStack
import errno
import fcntl
import gzip
import hashlib
import logging
import math
import os
from pathlib import Path
import re
import shlex
import signal
import stat
import shutil
import subprocess
import tempfile
import threading
import time


# This fragment is also executed on the compute hosts. /proc/<pid>/exe identifies
# the specific executable opened by this case even when the file is a hard link.
_STOP_OWNED = """import os, signal, sys, time
from pathlib import Path
paths = set(sys.argv[1:])
def matching():
    for process in Path('/proc').glob('[0-9]*/exe'):
        try:
            if os.readlink(process) in paths:
                yield int(process.parent.name)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
for sig in (signal.SIGTERM, signal.SIGKILL):
    for pid in matching():
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass
    for _ in range(50):
        if not any(matching()):
            sys.exit(0)
        time.sleep(0.1)
raise SystemExit('Could not stop case processes under ' + str(paths))
"""

# Zombie processes have exited and hold no files or service ports.
_ACTIVE = """ps -eo stat=,comm= | awk '$1 !~ /^Z/ && ($2=="storage_pool" || $2=="remote_node" || $2=="compute_server")'"""


def remote(client, command):
    _, stdout, stderr = client.exec_command(command)
    output = stdout.read().decode().strip()
    detail = stderr.read().decode().strip()
    if stdout.channel.recv_exit_status():
        raise RuntimeError(f'{command} failed: {detail or output}')
    return output


def parallel(function, nodes):
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        list(pool.map(function, nodes))


def link_image(source, target):
    target.parent.mkdir(parents=True)
    try:
        os.link(source, target)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        shutil.copy2(source, target)


GIB = 1024**3
# Leave room for undo/data growth at startup and for an orderly abort during a run.
START_HEADROOM = 4 * GIB
RUN_HEADROOM = 2 * GIB
WAL_SEGMENT = 16 * 1024**2


def wal_startup_bytes(settings, pool=None):
    config = settings['config']
    nodes = len(config['compute_node_config.json']['remote_compute_nodes']['remote_compute_node_ips'])
    size = config['storage_node_config.json']['local_storage_node'].get('wal_preallocate_size', '0MB')
    match = re.fullmatch(r'\s*(.+?)\s*(kB|MB|GB)\s*', size)
    if not match:
        raise ValueError(f'Invalid wal_preallocate_size: {size!r}')
    amount = float(match[1]) * {'kB': 1024, 'MB': 1024**2, 'GB': GIB}[match[2]]
    if not math.isfinite(amount) or amount < 0:
        raise ValueError(f'Invalid wal_preallocate_size: {size!r}')
    count = max(2, (int(amount) + WAL_SEGMENT - 1) // WAL_SEGMENT)
    missing = nodes * count
    if pool is not None:
        for path in pool.iterdir():
            match = re.fullmatch(r'BENCH_(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)', path.name)
            info = path.lstat()
            if (not match or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_size != WAL_SEGMENT):
                raise ValueError(f'Invalid benchmark WAL segment: {path}')
            if int(match[1]) < nodes and int(match[2]) < count:
                missing -= 1
    return missing * WAL_SEGMENT


def wal_startup_stats(report, reuse, required, missing):
    with (report / 'storage/storage_boot.log').open(errors='replace') as boot:
        for line in boot:
            match = re.fullmatch(r'wal_startup reuse=([01]) initialized=(\d+) elapsed_us=(\d+)', line.strip())
            if match:
                enabled, initialized, elapsed = map(int, match.groups())
                if enabled != reuse or initialized * WAL_SEGMENT != missing:
                    raise RuntimeError('Storage WAL initialization differs from the benchmark plan')
                return dict(reuse_wal_files=reuse, wal_startup_seconds=elapsed / 1e6,
                            wal_startup_initialized_segments=initialized,
                            wal_startup_reused_segments=(required - missing) // WAL_SEGMENT)
    if reuse:
        raise RuntimeError('Missing WAL reuse confirmation from storage')
    return {}  # Older storage binaries have no startup counters.


def check_space(directory, required=RUN_HEADROOM):
    free = shutil.disk_usage(directory).free
    if free < required:
        raise OSError(errno.ENOSPC, f'Benchmark paused: {free/GIB:.2f} GiB available, '
                      f'{required/GIB:.2f} GiB required', str(directory))


def check_wal_writer(storage):
    """Detect a lost writer even when the compute nodes are blocked on RPC."""
    if not (storage / '.benchmark-wal-started').is_dir():
        raise RuntimeError('Storage did not claim the benchmark WAL pool. Check the binary and boot log.')
    fd = os.open(storage.parents[2] / 'wal-pool', os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return  # Storage holds the exclusive lock.
        if not (storage / 'storage_timing_stats.txt').is_file():
            raise RuntimeError('Storage exited before finishing. Restart this mode from fresh data.')
    finally:
        os.close(fd)


def compress_page_details(report):
    for node in report.glob('node[0-9]*'):
        for name in ('page_cost.tsv', 'page_cost_prewarm.tsv', 'page_hold.tsv', 'gplm_page_hold.tsv'):
            source = node / name
            if not source.is_file():
                continue
            archive = node / (name + '.gz')
            pending = node / (name + '.gz.tmp')
            try:
                with source.open('rb') as raw, gzip.open(pending, 'wb', compresslevel=1) as out:
                    shutil.copyfileobj(raw, out)
                pending.replace(archive)
                source.unlink()
            finally:
                pending.unlink(missing_ok=True)


@contextmanager
def wal_batch_trace(report, enabled, trace_root):
    if not enabled:
        yield None
        return
    trace_root.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=trace_root) as directory:
        trace = Path(directory) / 'batches'
        yield trace
        archive = report / 'storage/wal-batches.trace.zst'
        if trace.exists():
            archive.parent.mkdir(parents=True, exist_ok=True)
            pending = archive.with_suffix('.zst.tmp')
            try:
                subprocess.run(['zstd', '-q', '-f', '-3', str(trace), '-o', str(pending)], check=True)
                pending.replace(archive)
            finally:
                pending.unlink(missing_ok=True)
        else:
            archive.unlink(missing_ok=True)
            logging.warning('No storage WAL batch trace available for %s', report)


@contextmanager
def execution(b, result_dir):
    workspace = Path(b.workspace)
    build = workspace / 'build'
    compute = build / 'compute_server/compute_server'
    servers = ('storage_server/storage_pool', 'remote_server/remote_node')
    for binary in (compute, *(build / name for name in servers)):
        if not os.access(binary, os.X_OK) or not binary.is_file():
            raise FileNotFoundError(f'Build the benchmark binary first: {binary}')
    scratch = workspace.parent / ".hybrid-benchmark-runtime"
    scratch.mkdir(mode=0o700, exist_ok=True)
    nodes = list(zip(b.compute_server_hostnames, b.compute_server_ports,
                     b.compute_server_usernames, b.compute_server_passwords))

    with (scratch / '.aliyun-multi-node.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('Another benchmark is using this cluster') from None
        # One private slot per result directory. A resume can reap its own orphan
        # processes and WAL even after SIGKILL, without touching another plan.
        result_dir = Path(result_dir).resolve()
        key = hashlib.sha256(os.fsencode(result_dir)).hexdigest()[:32]
        slot = scratch / ('plan-' + key)
        trace_root = Path('/dev/shm') / ('hybrid-benchmark-' + key)
        runtime = slot / 'case'
        runtime_build = runtime / 'build'
        binary = runtime_build / 'compute_server/compute_server'
        cached = slot / 'compute_server'
        marker = slot / 'report'
        logging.info('Benchmark runtime %s, results %s', slot, result_dir)
        compute_hash = hashlib.sha256(compute.read_bytes()).hexdigest()
        q = shlex.quote

        def stop_compute(client):
            remote(client, shlex.join(['python3', '-c', _STOP_OWNED, str(binary)]))

        def clear_node(node, target):
            with closing(b.ssh_client(*node)) as client:
                stop = shlex.join(['python3', '-c', _STOP_OWNED, str(binary)])
                remote(client, f'if test -d {q(str(target))}; then {stop} && rm -rf -- {q(str(target))}; fi')

        def clear_local(target):
            if not target.exists():
                return
            report = None
            if marker.is_file():
                candidate = (result_dir / marker.read_text()).resolve()
                if result_dir in candidate.parents:
                    report = candidate
            if runtime.exists():
                subprocess.run(['python3', '-c', _STOP_OWNED,
                                *(str(runtime_build/name) for name in servers)], check=True)
            # Keep the boot logs open while unlinking the WAL and undo. Even a
            # full filesystem can then write the diagnostics and failed status.
            with ExitStack() as files:
                logs = {}
                if report:
                    for service, log in [('storage_server', 'storage_boot.log'), ('remote_server', 'remote_boot.log')]:
                        source = runtime_build / service / log
                        if source.is_file():
                            logs[log] = files.enter_context(source.open('rb'))
                shutil.rmtree(target)
                if logs:
                    (report / 'storage').mkdir(parents=True, exist_ok=True)
                    for name, source in logs.items():
                        with (report / 'storage' / name).open('wb') as dest:
                            shutil.copyfileobj(source, dest)
            marker.unlink(missing_ok=True)

        def clear(target):
            try:
                parallel(lambda node: clear_node(node, target), nodes)
            finally:
                clear_local(target)

        def stage(node):
            with closing(b.ssh_client(*node)) as client:
                remote(client, f'mkdir -p {q(str(slot.parent))} && mkdir -m 700 {q(str(slot))}')
                with client.open_sftp() as sftp:
                    sftp.put(str(compute), str(cached))
                    sftp.chmod(str(cached), 0o755)
                digest = remote(client, f'sha256sum {q(str(cached))}').split()[0]
                if digest != compute_hash:
                    raise RuntimeError(f'Compute binary transfer failed on {node[0]}')

        def run_case(root, case, mode, settings, fingerprint):
            started = time.monotonic()
            report = Path(b.plan.result_path(root, case, mode)).resolve()
            reuse = settings.get('reuse_wal_files', False)
            required = missing = wal_startup_bytes(settings)
            if reuse:
                pool = slot / 'wal-pool'
                pool.mkdir(mode=0o700, exist_ok=True)
                missing = wal_startup_bytes(settings, pool)
            check_space(scratch, missing + START_HEADROOM)
            check_space(result_dir)
            marker.write_text(str(report.relative_to(result_dir)))
            logging.info('Case runtime %s, report %s', runtime, report)
            b.remote_workspace = str(runtime)
            b.remote_build_dir = str(runtime_build)
            b.compute_server_build_dir = str(binary.parent)

            def prepare(node):
                with closing(b.ssh_client(*node)) as client:
                    active = remote(client, _ACTIVE)
                    if active:
                        raise RuntimeError(f'{node[0]} already running database services: {active}')
                    remote(client, f'mkdir -p {q(str(binary.parent))} && ln {q(str(cached))} {q(str(binary))}')
                    if case['workload'] == 'tpcc':
                        inputs = [workspace/'config/tpcc_config.json',
                                  *(workspace/'workload/tpcc/tpcc_tables').glob('*.json')]
                        with client.open_sftp() as sftp:
                            for source in inputs:
                                target = runtime / source.relative_to(workspace)
                                remote(client, f'mkdir -p {q(str(target.parent))}')
                                sftp.put(str(source), str(target))

            with wal_batch_trace(report, settings.get('trace_wal_batches', False), trace_root) as trace:
                try:
                    active = subprocess.check_output(_ACTIVE, shell=True, text=True).strip()
                    if active:
                        raise RuntimeError(f'The benchmark host is already running database services: {active}')
                    for name in servers:
                        link_image(build/name, runtime_build/name)
                    if reuse:
                        (runtime_build / 'storage_server/.benchmark-wal-ready').touch(exist_ok=False)
                    if case['workload'] == 'tpcc':
                        (runtime/'config').mkdir()
                        shutil.copy2(workspace/'config/tpcc_config.json', runtime/'config')
                        (runtime/'workload').symlink_to(workspace/'workload', target_is_directory=True)
                    parallel(prepare, nodes)
                    b.ensure_compute_killed = stop_compute
                    metadata, overview = b.run_case_mode(root, case, mode, settings, fingerprint, wal_batch_trace=trace)
                finally:
                    clear(runtime)
            startup = wal_startup_stats(report, reuse, required, missing)
            metadata.update(startup)
            logging.info('WAL startup: %s', startup)
            compress_page_details(report)
            metadata['case_mode_wall_seconds'] = time.monotonic() - started
            b.plan.atomic_json(report / 'metadata.json', metadata)
            return metadata, overview

        original = (b.remote_workspace, b.remote_build_dir, b.compute_server_build_dir,
                    b.ensure_compute_killed, b.isolated_runtime)
        with ExitStack() as cleanup:
            if threading.current_thread() is threading.main_thread():
                def terminate(signum, frame):
                    raise SystemExit(128 + signum)
                cleanup.callback(signal.signal, signal.SIGTERM, signal.signal(signal.SIGTERM, terminate))
            def restore():
                (b.remote_workspace, b.remote_build_dir, b.compute_server_build_dir,
                 b.ensure_compute_killed, b.isolated_runtime) = original
            cleanup.callback(restore)
            b.isolated_runtime = True
            clear(slot)
            if trace_root.exists():
                shutil.rmtree(trace_root)
            slot.mkdir(mode=0o700)
            cleanup.callback(lambda: trace_root.rmdir() if trace_root.exists() else None)
            cleanup.callback(clear, slot)
            parallel(stage, nodes)
            yield run_case
