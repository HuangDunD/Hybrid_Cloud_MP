import csv
import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import test_multi_node as bench


class IdReusePlanTest(unittest.TestCase):
    def setUp(self):
        self.settings = dict(
            bench_names=['ycsb', 'smallbank', 'tpcc'], thread_num=1, modes=['lazy'],
            config={f'{name}_config.json': {name: {'id_reuse_prob': prob, 'id_reuse_window_size': 64}}
                    for name, prob in [('ycsb', 0.25), ('smallbank', 0)]},
            attempts={'ycsb': 10, 'smallbank': 10, 'tpcc': 10}, run_mode='count',
            run_seconds=1, prewarm_seconds=0, use_zipfian=True, zipfian_theta=[0.6],
            tx_hot_list=[90], local_ratios=[0.5], write_txn_ratios=[0.5],
            hybrid_skew_thresholds=[0.2], hot_key_top_ns=[100], id_reuse_window_size=64)

    def test_defaults_sweep_and_round_trip(self):
        cases = bench.plan.generate(self.settings, 2)
        self.assertEqual([c['id_reuse_prob'] for c in cases], [0.25, 0.0, None])
        self.assertEqual([c['id_reuse_window_size'] for c in cases], [64, 64, None])
        self.settings['id_reuse_probs'] = [0, 0.8, 0]
        self.settings['id_reuse_window_size'] = 32
        cases = bench.plan.generate(self.settings, 2)
        self.assertEqual([(c['workload'], c['id_reuse_prob']) for c in cases],
                         [('ycsb', 0.0), ('ycsb', 0.8), ('smallbank', 0.0),
                          ('smallbank', 0.8), ('tpcc', None)])
        self.assertEqual([c['id_reuse_window_size'] for c in cases], [32, 32, 32, 32, None])
        self.assertTrue(any(c['directory'].endswith('-reuse0.8-win32') for c in cases))
        with tempfile.TemporaryDirectory() as tmp:
            bench.plan.write_plan(tmp, cases)
            self.assertEqual(bench.fingerprint(bench.plan.read_plan(tmp)), bench.fingerprint(cases))

    def test_legacy_plan_preserves_case_identity(self):
        for missing in [('id_reuse_window_size',), ('id_reuse_prob', 'id_reuse_window_size')]:
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                cases = bench.plan.generate(self.settings, 2)
                for case in cases:
                    for field in missing:
                        del case[field]
                    case['directory'] = bench.plan.case_name(case)
                with (Path(tmp) / 'case_plan.tsv').open('w', newline='') as f:
                    writer = csv.DictWriter(f, fieldnames=[k for k in bench.plan.FIELDS if k not in missing],
                                            delimiter='\t')
                    writer.writeheader()
                    writer.writerows(dict(c, modes=','.join(c['modes'])) for c in cases)
                self.assertEqual(bench.fingerprint(bench.plan.read_plan(tmp)), bench.fingerprint(cases))

    def test_invalid_plans_fail_before_deployment(self):
        for prob in [-0.1, 1.1, float('nan')]:
            with self.subTest(prob=prob), self.assertRaises(ValueError):
                bench.plan.generate(dict(self.settings, id_reuse_probs=[prob]), 2)
        for window in [0, -1]:
            with self.subTest(window=window), self.assertRaises(ValueError):
                bench.plan.generate(dict(self.settings, id_reuse_window_size=window), 2)
        for overrides in [dict(use_zipfian=False), dict(bench_names=['tpcc'])]:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                bench.plan.generate(dict(self.settings, id_reuse_probs=[0.8], **overrides), 2)
        fallback = dict(self.settings, id_reuse_window_size=None)
        fallback['config']['ycsb_config.json']['ycsb']['id_reuse_window_size'] = 0
        with self.assertRaisesRegex(ValueError, 'window_size'):
            bench.plan.generate(fallback, 2)

    def test_cli_overrides(self):
        args = bench.parse_options(['--id-reuse-probs', '0.9', '0.5', '0.0',
                                    '--id-reuse-window-size', '32'])
        self.assertEqual(args.id_reuse_probs, [0.9, 0.5, 0.0])
        self.assertEqual(args.id_reuse_window_size, 32)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            bench.parse_options(['--id-reuse-window-size', '0'])
