import contextlib
import io
import json
from pathlib import Path
import random
import tempfile
import unittest
from unittest.mock import Mock, patch

import test_multi_node as bench


class PPSPlanTest(unittest.TestCase):
    def make_plan(self, *args):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            root = Path(tmp, 'plan')
            bench.main(['--workloads', 'pps', '--plan-only', '--result-dir', str(root), *args])
            saved = json.loads((root / 'config.json').read_text())
            cases = bench.plan.read_plan(root)
            self.assertEqual(bench.plan.generate(saved, 3), cases)
            self.assertEqual(bench.fingerprint(cases), saved['plan_fingerprint'])
            return saved, cases

    def test_default_cases_share_catalog_and_load_prefix(self):
        original = bench.run_settings()['config']
        saved, cases = self.make_plan('--modes', 'lazy', '2pc-cornus', 'hybrid', '--threads', '8')
        self.assertEqual([c['pps_products'] for c in cases], [300, 1500, 6000])
        pipeline = saved['config']['compute_node_config.json']['hybrid_pipeline']
        self.assertEqual([pipeline[name + '_seconds'] for name in ('baseline', 'calibration', 'evaluation')],
                         [30, 30, 30])
        rng = random.Random(42)
        samples = [rng.sample(range(9000), 6) for _ in range(6000)]
        for case in cases:
            n = case['pps_products']
            self.assertIn(f'-pps-t8-products{n}-', case['directory'])
            self.assertTrue(case['directory'].endswith('-seed42'))
            self.assertEqual((case['pps_items'], case['pps_external']), (6, -1))
            self.assertNotIn('pps_catalog', case)
            for mode, system in [('lazy', 'lazy'), ('2pc-cornus', '2pc'), ('hybrid', 'mix')]:
                self.assertEqual(bench.compute_args(case, mode, 2), f'ycsb {system} 8 1.0 1.0 2')
                for node in (None, 0, 1, 2):
                    files = bench.case_configs(saved['config'], case, mode, node)
                    self.assertIs(files['storage_node_config.json']['local_storage_node']['random_generate'], False)
                    y = files['ycsb_config.json']['ycsb']
                    self.assertEqual((y['num_record'], y['pps_products'], y['pps_seed']), (9000 + n, n, 42))
                    self.assertEqual((y['pps_items'], y['pps_external']), (6, -1))
                    self.assertEqual((y['use_zipfian'], y['write_owner_count'], y['id_reuse_prob']), (0, 0, 0))
                    self.assertEqual(y['pps_catalog'], samples[:n])
        self.assertEqual(bench.run_settings()['config'], original)

    def test_seed_and_size_sweep(self):
        saved, cases = self.make_plan('--pps-products', '1500', '300', '1500', '--pps-seed', '0', '--modes', 'lazy')
        self.assertEqual([c['pps_products'] for c in cases], [1500, 300])
        self.assertEqual([c['run_seconds'] for c in cases], [30, 30])
        single, (case,) = self.make_plan('--pps-products', '300', '--pps-seed', '0', '--run-seconds', '180',
                                         '--modes', 'hybrid')
        self.assertEqual(case['run_seconds'], 180)
        self.assertEqual(single['config']['ycsb_config.json']['ycsb']['pps_catalog'],
                         saved['config']['ycsb_config.json']['ycsb']['pps_catalog'][:300])
        with self.assertRaisesRegex(ValueError, 'catalog'):
            bench.case_configs(single['config'], cases[0], 'lazy', None)

    def test_part_counts_and_sourcing(self):
        for items, external in [(1, 0), (2, 1), (7, 2), (24, 24), (24, -1)]:
            with self.subTest(items=items, external=external):
                saved, cases = self.make_plan('--pps-products', '300', '1500', '--pps-items', str(items),
                                              '--pps-external', str(external), '--modes', 'lazy')
                catalog = saved['config']['ycsb_config.json']['ycsb']['pps_catalog']
                self.assertEqual(len(catalog), 1500)
                for product, parts in enumerate(catalog):
                    self.assertEqual(len(parts), items)
                    self.assertEqual(len(set(parts)), items)
                    self.assertTrue(all(0 <= k < 9000 for k in parts))
                    if external != -1:
                        self.assertEqual(sum(k % 3 != product % 3 for k in parts), external)
                if external == -1:
                    rng = random.Random(42)
                    self.assertEqual(catalog, [rng.sample(range(9000), items) for _ in range(1500)])
                self.assertEqual(catalog[:300], bench.pps_catalog(300, 42, items, external))
                for case in cases:
                    self.assertIn(f'-items{items}-external{external}-seed42', case['directory'])
                    for node in (None, 2):
                        y = bench.case_configs(saved['config'], case, 'lazy', node)['ycsb_config.json']['ycsb']
                        self.assertEqual((y['pps_items'], y['pps_external']), (items, external))
                        self.assertEqual(y['pps_catalog'], catalog[:case['pps_products']])

    def test_incompatible_cases(self):
        for extra in [['--pps-products', '0'], ['--pps-products', '10'], ['--pps-seed', '-1'],
                      ['--pps-seed', str(2**32)], ['--pps-items', '0'], ['--pps-items', '25'],
                      ['--pps-external', '-2'], ['--pps-external', '7'],
                      ['--pps-items', '3', '--pps-external', '4']]:
            with self.subTest(extra=extra), self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                bench.parse_options(['--workloads', 'pps', *extra])
        with patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            for extra in [['ycsb'], ['--run-mode', 'count'], ['--zipf-theta', '0.5'],
                          ['--id-reuse-probs', '0.1'], ['--write-txn-ratios', '0.7'], ['--tenant-seed', '0']]:
                with self.subTest(extra=extra), self.assertRaises(ValueError):
                    bench.main(['--dry-run', '--workloads', 'pps', *extra])
            with self.assertRaisesRegex(ValueError, 'pps alone'):
                bench.main(['--dry-run', '--workloads', 'ycsb', '--pps-products', '300'])
        with patch.object(bench, 'compute_server_hostnames', ['a', 'b']), self.assertRaisesRegex(ValueError, '3 nodes'):
            bench.main(['--dry-run', '--workloads', 'pps'])

    def test_sample_readback_rejects_wrong_origin_or_recipe(self):
        saved, (case,) = self.make_plan('--pps-products', '300', '--modes', 'lazy',
                                        '--pps-items', '9', '--pps-external', '3')
        y = bench.case_configs(saved['config'], case, 'lazy', 1)['ycsb_config.json']['ycsb']
        header = dict(bench_name='pps', thread_num=2, pps_products=300, pps_seed=42, pps_items=9, pps_external=3,
                      pps_catalog_sha256=bench.fingerprint(y['pps_catalog']))
        client = Mock()
        sftp = client.open_sftp.return_value

        def sample(name, path):
            lane = int(Path(name).stem.rsplit('_', 1)[1])
            lines = ['home\tlane\tindex\tproduct' + ''.join(f'\tpart{i}' for i in range(y['pps_items']))]
            for i in range(32):
                product = 3*i+1
                lines.append('\t'.join(map(str, [1, lane, i, product, *y['pps_catalog'][product]])))
            Path(path).write_text('\n'.join(lines) + '\n')

        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'sftp_get'), patch.object(bench, 'read_kv', return_value={}):
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': y}))]
            sftp.get.side_effect = sample
            bench.fetch_node_results(client, 1, tmp, '/build', header)
            self.assertEqual(sftp.get.call_count, 2)
            path = Path(tmp, 'node1', 'pps_sample_1.tsv')
            with self.assertRaisesRegex(RuntimeError, 'origin'):
                bench.verify_pps_sample(path, 0, 1, y['pps_catalog'])
            y['pps_catalog'][1].reverse()
            with self.assertRaisesRegex(RuntimeError, 'catalog'):
                bench.verify_pps_sample(path, 1, 1, y['pps_catalog'])
            sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'ycsb': y}))]
            with self.assertRaisesRegex(RuntimeError, 'configuration differs'):
                bench.fetch_node_results(client, 1, tmp, '/build', header)
