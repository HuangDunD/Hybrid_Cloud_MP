import errno
import fcntl
import gzip
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tools.benchmark import aliyun_runtime as runtime


class BenchmarkRuntimeTest(unittest.TestCase):
    def test_lost_writer_requires_a_completed_storage_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool = Path(tmp) / 'wal-pool'
            pool.mkdir()
            storage = Path(tmp) / 'case/build/storage_server'
            (storage / '.benchmark-wal-started').mkdir(parents=True)
            fd = os.open(pool, os.O_RDONLY | os.O_DIRECTORY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                runtime.check_wal_writer(storage)
            finally:
                os.close(fd)
            with self.assertRaisesRegex(RuntimeError, 'Storage exited'):
                runtime.check_wal_writer(storage)
            (storage / 'storage_timing_stats.txt').touch()
            runtime.check_wal_writer(storage)

    def test_reuse_budget_and_storage_confirmation(self):
        settings = {'config': {
            'compute_node_config.json': {'remote_compute_nodes': {'remote_compute_node_ips': [1, 2]}},
            'storage_node_config.json': {'local_storage_node': {}}}}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pool = root / 'pool'
            pool.mkdir()
            for name in ('BENCH_0.0', 'BENCH_0.1', 'BENCH_0.2', 'BENCH_1.0'):
                with (pool / name).open('wb') as segment:
                    segment.truncate(runtime.WAL_SEGMENT)
            required = runtime.wal_startup_bytes(settings)
            missing = runtime.wal_startup_bytes(settings, pool)
            self.assertEqual(missing, runtime.WAL_SEGMENT)  # Surplus on node 0 cannot cover node 1.
            (pool / 'BENCH_1.1').symlink_to(pool / 'BENCH_0.0')
            with self.assertRaises(ValueError):
                runtime.wal_startup_bytes(settings, pool)
            boot = root / 'storage/storage_boot.log'
            boot.parent.mkdir()
            boot.write_text('wal_startup reuse=1 initialized=1 elapsed_us=250000\n')
            stats = runtime.wal_startup_stats(root, True, required, missing)
            self.assertEqual(stats['wal_startup_reused_segments'], 3)
            self.assertEqual(stats['wal_startup_seconds'], 0.25)
            with self.assertRaises(RuntimeError):
                runtime.wal_startup_stats(root, True, required, 0)
            boot.write_text('')
            with self.assertRaises(RuntimeError):
                runtime.wal_startup_stats(root, True, required, missing)

    def test_space_budget_uses_storage_wal_streams(self):
        cfg = {'compute_node_config.json': {'remote_compute_nodes': {'remote_compute_node_ips': [1, 2, 3]}},
               'storage_node_config.json': {'local_storage_node': {'wal_preallocate_size': '8GB'}}}
        self.assertEqual(runtime.wal_startup_bytes({'config': cfg}), 24 * runtime.GIB)
        cfg['storage_node_config.json']['local_storage_node']['wal_preallocate_size'] = '32.01 MB'
        self.assertEqual(runtime.wal_startup_bytes({'config': cfg}), 3 * 48 * 1024**2)
        with patch.object(runtime.shutil, 'disk_usage', return_value=SimpleNamespace(free=runtime.GIB)):
            with self.assertRaises(OSError) as raised:
                runtime.check_space('/unused')
            self.assertEqual(raised.exception.errno, errno.ENOSPC)

    def test_failed_case_releases_database_and_retains_boot_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Path(tmp) / 'workspace'
            for name in ('compute_server/compute_server', 'remote_server/remote_node', 'storage_server/storage_pool'):
                binary = workspace / 'build' / name
                binary.parent.mkdir(parents=True)
                binary.write_bytes(b'placeholder')
                binary.chmod(0o700)
            results = Path(tmp) / 'results'
            results.mkdir()
            report = results / 'case_001' / 'lazy'
            def fail(*args, **kwargs):
                storage = Path(bench.remote_build_dir) / 'storage_server'
                (storage / 'LOG_FILE_0.0').write_bytes(b'wal')
                (storage / 'UNDO_0.pages').write_bytes(b'undo')
                (storage / 'storage_boot.log').write_text('why the case failed')
                raise RuntimeError('failed during measurement')
            bench = SimpleNamespace(
                workspace=workspace, remote_workspace='original', remote_build_dir='original',
                compute_server_build_dir='original', ensure_compute_killed=None, isolated_runtime=False,
                compute_server_hostnames=[], compute_server_ports=[], compute_server_usernames=[],
                compute_server_passwords=[], run_case_mode=fail,
                plan=SimpleNamespace(result_path=lambda *args: report))
            settings = {'config': {
                'compute_node_config.json': {'remote_compute_nodes': {'remote_compute_node_ips': []}},
                'storage_node_config.json': {'local_storage_node': {}}}}
            with patch.object(runtime, 'parallel'), patch.object(runtime, 'check_space'), \
                    patch.object(runtime.subprocess, 'check_output', return_value=''):
                with self.assertRaisesRegex(RuntimeError, 'failed during measurement'):
                    with runtime.execution(bench, results) as run_case:
                        run_case(results, {'workload': 'ycsb'}, 'lazy', settings, 'fingerprint')
            self.assertEqual((report / 'storage/storage_boot.log').read_text(), 'why the case failed')
            self.assertEqual(list(workspace.parent.glob('.hybrid-benchmark-runtime/plan-*')), [])
            self.assertFalse(bench.isolated_runtime)
            self.assertEqual(bench.remote_build_dir, 'original')

    def test_compressed_details_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp)
            node = report / 'node0'
            node.mkdir()
            raw = node / 'page_cost_prewarm.tsv'
            raw.write_bytes(b'operation\tcount\nlazy_acquire\t13\n')
            expected = raw.read_bytes()
            runtime.compress_page_details(report)
            runtime.compress_page_details(report)
            self.assertFalse(raw.exists())
            self.assertEqual(gzip.decompress(raw.with_suffix('.tsv.gz').read_bytes()), expected)
