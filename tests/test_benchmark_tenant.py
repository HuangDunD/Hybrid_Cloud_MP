import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call, patch

import test_multi_node as bench


class TenantPlanTest(unittest.TestCase):
    def plan(self, *args):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            root = Path(tmp, 'plan')
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb-tenant', *args])
            saved = json.loads((root / 'config.json').read_text())
            cases = bench.plan.read_plan(root)
            self.assertEqual(bench.plan.generate(saved, 3), cases)
            self.assertEqual(saved['plan_fingerprint'], bench.fingerprint(cases))
            return saved, cases

    def test_default_plan_and_node_configs(self):
        original = bench.run_settings()['config']
        saved, (case,) = self.plan('--threads', '8', '--modes', 'lazy', '2pc-cornus', 'hybrid')
        self.assertEqual((case['tenant_shared_percent'], case['tenant_seed'], case['local_ratio']), (50, 42, .75))
        self.assertEqual((case['access_pattern'], case['write_txn_ratio'], case['id_reuse_prob']), ('theta', .5, 0))
        pipeline = saved['config']['compute_node_config.json']['hybrid_pipeline']
        self.assertEqual([pipeline[stage + '_seconds'] for stage in ('baseline', 'calibration', 'evaluation')],
                         [30, 30, 30])
        self.assertEqual(case['run_seconds'], 420)
        for mode, system in [('lazy', 'lazy'), ('2pc-cornus', '2pc'), ('hybrid', 'mix')]:
            self.assertEqual(bench.compute_args(case, mode, 1), f'ycsb {system} 8 0.5 0.75 1')
            for node in (None, 0, 1, 2):
                files = bench.case_configs(saved['config'], case, mode, node)
                self.assertIs(files['storage_node_config.json']['local_storage_node']['random_generate'], False)
                y = files['ycsb_config.json']['ycsb']
                self.assertEqual((y['num_record'], y['use_zipfian'], y['id_reuse_prob']), (28800, 1, 0))
                self.assertEqual((y['tenant_shared_percent'], y['tenant_seed']), (50, 42))
        self.assertEqual(bench.run_settings()['config'], original)
        plain = bench.plan.generate(bench.run_settings(), 3)[0]
        self.assertNotIn('tenant_shared_percent', plain)
        self.assertNotIn('tenant_seed', plain)

    def test_random_write_pattern_keeps_legacy_plan(self):
        saved, cases = self.plan()
        explicit, other = self.plan('--tenant-write-pattern', 'random')
        self.assertEqual(cases, other)
        self.assertEqual(saved['config'], explicit['config'])
        self.assertNotIn('tenant_write_pattern', cases[0])
        self.assertNotIn('tenant_write_pattern', saved['config']['ycsb_config.json']['ycsb'])

    def test_matched_write_patterns(self):
        for pattern in ('matched', 'single', 'split'):
            with self.subTest(pattern=pattern):
                saved, (case,) = self.plan('--modes', 'lazy', '2pc-cornus', 'hybrid',
                                           '--tenant-write-pattern', pattern)
                self.assertEqual((case['tenant_write_pattern'], case['write_txn_ratio']), (pattern, .7))
                self.assertTrue(case['directory'].endswith('-writes-' + pattern))
                self.assertNotIn('tenant_write_local_percent', case)
                for mode in case['modes']:
                    for node in (None, 0, 1, 2):
                        y = bench.case_configs(saved['config'], case, mode, node)['ycsb_config.json']['ycsb']
                        self.assertEqual(y['tenant_write_pattern'], pattern)
                        self.assertNotIn('tenant_write_local_percent', y)
                        if node is not None:
                            self.assertEqual((y['read_percent'], y['write_percent']), (30, 70))
                with self.assertRaisesRegex(ValueError, '7 writes'):
                    self.plan('--tenant-write-pattern', pattern, '--write-txn-ratios', '.7', '.5')

    def test_single_write_locality(self):
        for percent in (0, 67, 100):
            with self.subTest(percent=percent):
                saved, (case,) = self.plan('--modes', 'lazy', '2pc-cornus', 'hybrid',
                                           '--tenant-write-pattern', 'single',
                                           '--tenant-write-local-percent', str(percent))
                self.assertEqual(case['tenant_write_local_percent'], percent)
                self.assertTrue(case['directory'].endswith(f'-writes-single-localwrite{percent}'))
                for mode in case['modes']:
                    for node in (None, 0, 1, 2):
                        y = bench.case_configs(saved['config'], case, mode, node)['ycsb_config.json']['ycsb']
                        self.assertIs(type(y['tenant_write_local_percent']), int)
                        self.assertEqual(y['tenant_write_local_percent'], percent)
        for pattern in ('random', 'matched', 'split'):
            with self.subTest(pattern=pattern), self.assertRaisesRegex(ValueError, 'requires single'):
                self.plan('--tenant-write-pattern', pattern, '--tenant-write-local-percent', '0')

    def test_standalone_duration_and_explicit_overrides(self):
        _, (case,) = self.plan('--modes', 'lazy', '2pc-cornus')
        self.assertEqual(case['run_seconds'], 30)
        saved, (case,) = self.plan('--modes', 'hybrid', '--run-seconds', '360', '--baseline-seconds', '45')
        pipeline = saved['config']['compute_node_config.json']['hybrid_pipeline']
        self.assertEqual((pipeline['baseline_seconds'], pipeline['calibration_seconds'],
                          pipeline['evaluation_seconds'], case['run_seconds']), (45, 30, 30, 360))

    def test_count_mode_sweep_and_boundaries(self):
        for shared, seed in [(0, 0), (71, 123), (100, 2**32 - 1)]:
            saved, cases = self.plan('--run-mode', 'count', '--modes', 'lazy', '2pc-cornus',
                                     '--tenant-shared-percent', str(shared), '--tenant-seed', str(seed),
                                     '--zipf-theta', '0', '.95', '--write-txn-ratios', '0', '.7', '1')
            self.assertEqual(len(cases), 6)
            for c in cases:
                self.assertEqual((c['local_ratio'], c['tenant_seed']), (1 - shared / 200, seed))
                self.assertIn(f'-shared{shared}-seed{seed}', c['directory'])
                y = bench.case_configs(saved['config'], c, 'lazy', 1)['ycsb_config.json']['ycsb']
                self.assertEqual((y['tenant_shared_percent'], y['tenant_seed']), (shared, seed))
                self.assertEqual(y['zipf_theta'], c['pattern_value'])
                self.assertEqual(y['write_percent'], round(100 * c['write_txn_ratio']))
                self.assertEqual(y['read_percent'] + y['write_percent'], 100)
        saved['config']['ycsb_config.json']['ycsb']['write_owner_count'] = 1
        with self.assertRaisesRegex(ValueError, 'write_owner_count'):
            bench.plan.generate(saved, 3)

    def test_reject_incompatible_options(self):
        for option, value in [('--tenant-shared-percent', '-1'), ('--tenant-shared-percent', '101'),
                              ('--tenant-seed', '-1'), ('--tenant-seed', str(2**32)),
                              ('--tenant-write-local-percent', '-1'), ('--tenant-write-local-percent', '101'),
                              ('--tenant-write-local-percent', '50.5'),
                              ('--tenant-write-pattern', 'invalid')]:
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                bench.parse_options(['--workloads', 'ycsb-tenant', option, value])
        with patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            for extra in [['ycsb'], ['--zipf-theta', '1'], ['--write-txn-ratios', '.55'],
                          ['--friend-seed', '0'], ['--id-reuse-probs', '.1'], ['--ycsb-shared-percent', '50']]:
                with self.subTest(extra=extra), self.assertRaises(ValueError):
                    bench.main(['--dry-run', '--workloads', 'ycsb-tenant', *extra])
            with self.assertRaises(ValueError):
                bench.main(['--dry-run', '--workloads', 'ycsb', '--tenant-seed', '0'])
            with self.assertRaisesRegex(ValueError, 'ycsb-tenant alone'):
                bench.main(['--dry-run', '--workloads', 'ycsb', '--tenant-write-pattern', 'single'])
        with patch.object(bench, 'compute_server_hostnames', ['a', 'b']), self.assertRaisesRegex(ValueError, '3 nodes'):
            bench.main(['--dry-run', '--workloads', 'ycsb-tenant'])

    def test_collects_each_workers_sample_and_checks_config(self):
        client = Mock()
        sftp = client.open_sftp.return_value
        header = dict(bench_name='ycsb-tenant', thread_num=2, zipf_theta=.8, write_txn_ratio=.7,
                      tenant_shared_percent=25, tenant_seed=23, id_reuse_prob=0, id_reuse_window_size=64)
        y = dict(use_zipfian=1, zipf_theta=.8, num_record=28800, write_percent=70,
                 tenant_shared_percent=25, tenant_seed=23, id_reuse_prob=0, id_reuse_window_size=64)
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'sftp_get'), patch.object(bench, 'read_kv', return_value={}):
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': y}))]
            bench.fetch_node_results(client, 1, tmp, '/build', header)
            names = [f'ycsb_tenant_sample_{lane}.tsv' for lane in range(2)]
            self.assertEqual(sftp.get.call_args_list, [
                call('/build/compute_server/' + name, str(Path(tmp, 'node1', name))) for name in names])
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': dict(y, tenant_seed=24)}))]
            with self.assertRaisesRegex(RuntimeError, 'configuration differs'):
                bench.fetch_node_results(client, 1, tmp, '/build', header)
            header['tenant_write_pattern'] = 'matched'
            for actual in (y, dict(y, tenant_write_pattern='split')):
                sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': actual}))]
                with self.assertRaisesRegex(RuntimeError, 'configuration differs'):
                    bench.fetch_node_results(client, 1, tmp, '/build', header)
            y['tenant_write_pattern'] = 'matched'
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': y}))]
            bench.fetch_node_results(client, 1, tmp, '/build', header)
            header.update(tenant_write_pattern='single', tenant_write_local_percent=0)
            y['tenant_write_pattern'] = 'single'
            for actual in (y, dict(y, tenant_write_local_percent=1), dict(y, tenant_write_local_percent=False)):
                sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': actual}))]
                with self.assertRaisesRegex(RuntimeError, 'configuration differs'):
                    bench.fetch_node_results(client, 1, tmp, '/build', header)
            y['tenant_write_local_percent'] = 0
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': y}))]
            bench.fetch_node_results(client, 1, tmp, '/build', header)
