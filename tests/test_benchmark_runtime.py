import errno
import gzip
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tools.benchmark import aliyun_runtime as runtime


class BenchmarkRuntimeTest(unittest.TestCase):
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
