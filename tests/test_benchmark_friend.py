import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import test_multi_node as bench


class FriendPlanTest(unittest.TestCase):
    def test_fig6_sweep_and_node_configs(self):
        workloads = ['ycsb-friend', 'smallbank-friend', 'tpcc-friend', 'tatp-friend', 'sysbench-friend']
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'local_ratios', [.1, .5, .9]):
            root = Path(tmp) / 'plan'
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', *workloads,
                        '--modes', 'lazy', 'hybrid', '2pc-cornus', '--run-seconds', '60',
                        '--affinity-txn-ratios', '0', '.2', '.4', '.6', '.8', '1', '--friend-seed', '7'])
            settings = json.loads((root / 'config.json').read_text())
            self.assertNotIn('local_ratios', settings)
            cases = bench.plan.read_plan(root)
            self.assertEqual(bench.fingerprint(cases), settings['plan_fingerprint'])
            self.assertEqual(len(cases), 30)
            self.assertEqual([c['workload'] for c in cases[::6]], workloads)
            self.assertEqual([c['affinity_txn_ratio'] for c in cases[:6]], [0, .2, .4, .6, .8, 1])
            for case in cases:
                self.assertEqual(case['pattern_value'], .8)
                self.assertEqual(case['local_ratio'], .5)
                self.assertIn('-lr0.5', case['directory'])
                self.assertIn(f"-aff{case['affinity_txn_ratio']:g}-seed7", case['directory'])
                self.assertIsNone(case['id_reuse_prob'])
                base = bench.base_workload(case['workload'])
                for mode in case['modes']:
                    args = bench.compute_args(case, mode, 1).split()
                    self.assertEqual(args, [base, {'2pc-cornus': '2pc', 'hybrid': 'mix'}.get(mode, mode),
                                            str(case['threads']), str(case['write_txn_ratio']), '1'])
                    files = bench.case_configs(settings['config'], case, mode, 1)
                    local = files['compute_node_config.json']['local_compute_node']
                    self.assertEqual(local['affinity_txn_ratio'], case['affinity_txn_ratio'])
                    self.assertEqual(local['friend_seed'], 7)
                    self.assertEqual(local['friend_local_ratio'], .5)
                    config = files[base + '_config.json'][base]
                    self.assertEqual(config['zipf_theta'], .8)
                    if base in bench.ID_REUSE_WORKLOADS:
                        self.assertEqual(config['id_reuse_prob'], 0)

    def test_locality_sweeps_are_independent(self):
        settings = dict(bench.run_settings(), bench_names=['ycsb', 'ycsb-friend'],
                        local_ratios=[0, .5, 1], write_txn_ratios=[.9], id_reuse_probs=[0],
                        friend_local_ratios=[0, .9], affinity_txn_ratios=[0, .8], thread_num=8, friend_zipfian_theta=[.95])
        cases = bench.plan.generate(settings, 3)
        self.assertEqual([c['local_ratio'] for c in cases], [0, .5, 1, 0, 0, .9, .9])
        self.assertEqual(bench.compute_args(cases[1], 'lazy', 2), 'ycsb lazy 8 0.9 0.5 2')
        self.assertEqual(bench.compute_args(cases[-1], 'lazy', 2), 'ycsb lazy 8 0.9 2')
        with tempfile.TemporaryDirectory() as tmp:
            bench.plan.write_plan(tmp, cases)
            self.assertEqual(bench.plan.read_plan(tmp), cases)
            # Historical result directories include the old locality value.
            old = dict(cases[-1], case_id=1, local_ratio=.1)
            old['directory'] = bench.plan.case_name(old)
            self.assertIn('-lr0.1-', old['directory'])
            bench.plan.write_plan(tmp, [old])
            self.assertEqual(bench.plan.read_plan(tmp), [old])

    def test_friend_locality_options(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'plan'
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb-friend',
                        '--friend-local-ratios', '.9', '.5', '.1', '.5'])
            self.assertEqual([c['local_ratio'] for c in bench.plan.read_plan(root)], [.9, .5, .1])
            legacy = Path(tmp) / 'global'
            bench.main(['--plan-only', '--result-dir', str(legacy), '--workloads', 'ycsb-friend',
                        '--friend-global-anchors'])
            self.assertIsNone(bench.plan.read_plan(legacy)[0]['local_ratio'])
        settings = dict(bench.run_settings(), bench_names=['ycsb-friend'])
        settings.pop('friend_local_ratios')
        old = bench.plan.generate(settings, 3)[0]
        self.assertIsNone(old['local_ratio'])
        self.assertNotIn('-lr', old['directory'])
        files = bench.case_configs(settings['config'], old, 'lazy', 0)
        self.assertNotIn('friend_local_ratio', files['compute_node_config.json']['local_compute_node'])
        for ratios in ([], [-.1], [1.1], [float('nan')]):
            with self.assertRaises(ValueError):
                bench.plan.generate(dict(settings, friend_local_ratios=ratios), 3)

    def test_smallbank_experiment_scale_and_skew(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'plan'
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'smallbank-friend',
                        '--threads', '16', '--smallbank-accounts', '10000000',
                        '--friend-zipf-theta', '0.1', '0.6', '0.8', '0.9', '1.1'])
            settings = json.loads((root / 'config.json').read_text())
            cases = bench.plan.read_plan(root)
            self.assertEqual([c['pattern_value'] for c in cases], [.1, .6, .8, .9, 1.1])
            self.assertEqual(cases[0]['threads'], 16)
            for node in [None, 0, 1, 2]:
                files = bench.case_configs(settings['config'], cases[-1], 'lazy', node)
                self.assertEqual(files['smallbank_config.json']['smallbank']['num_accounts'], 10000000)

    def test_mixed_plan_keeps_windows_and_graph_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'plan'
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb', 'ycsb-friend',
                        '--id-reuse-probs', '0', '0.5', '--friend-zipf-theta', '.95', '.6'])
            a, b, c, d = bench.plan.read_plan(root)
            self.assertEqual((a['id_reuse_prob'], b['id_reuse_prob']), (0, .5))
            self.assertIsNone(b['affinity_txn_ratio'])
            self.assertEqual((c['pattern_value'], d['pattern_value']), (.95, .6))
            self.assertEqual((c['affinity_txn_ratio'], d['friend_seed']), (.8, 42))

    def test_anchor_sweep_and_compute_settings(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'plan'
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb-friend',
                        '--modes', 'lazy', 'hybrid', '2pc-cornus', '--friend-zipf-theta', '.95',
                        '--affinity-txn-ratios', '.9', '--write-txn-ratios', '.9',
                        '--friend-anchor-reuse-probs', '.9', '.5', '.1', '.5'])
            saved = json.loads((root / 'config.json').read_text())
            cases = bench.plan.read_plan(root)
            self.assertEqual(bench.fingerprint(cases), saved['plan_fingerprint'])
            self.assertEqual([c['friend_anchor_reuse_prob'] for c in cases], [.9, .5, .1])
            for case in cases:
                p = case['friend_anchor_reuse_prob']
                self.assertEqual(case['pattern_value'], .95)
                self.assertEqual(case['write_txn_ratio'], .9)
                self.assertEqual(case['local_ratio'], .5)
                self.assertIsNone(case['id_reuse_prob'])
                self.assertTrue(case['directory'].endswith(f'-aff0.9-seed42-anchor{p}-win64'))
                for mode in case['modes']:
                    files = bench.case_configs(saved['config'], case, mode, 0)
                    local = files['compute_node_config.json']['local_compute_node']
                    self.assertEqual(local['friend_anchor_reuse_prob'], p)
                    self.assertEqual(local['friend_anchor_reuse_window_size'], 64)
                    self.assertEqual(local['affinity_txn_ratio'], .9)
                    self.assertEqual(files['ycsb_config.json']['ycsb']['id_reuse_prob'], 0)

    def test_anchor_sweep_only_expands_friend_workloads(self):
        settings = dict(bench.run_settings(), bench_names=['ycsb', *bench.FRIEND_WORKLOADS],
                        id_reuse_probs=[.3], friend_anchor_reuse_probs=[0, .5, 1],
                        friend_anchor_reuse_window_size=8)
        regular, *friends = bench.plan.generate(settings, 3)
        self.assertEqual(regular['id_reuse_prob'], .3)
        self.assertIsNone(regular['friend_anchor_reuse_prob'])
        self.assertIsNone(regular['friend_anchor_reuse_window_size'])
        self.assertNotIn('-anchor', regular['directory'])
        self.assertEqual(len(friends), 3 * len(bench.FRIEND_WORKLOADS))
        for case in friends:
            files = bench.case_configs(settings['config'], case, 'lazy', 0)
            local = files['compute_node_config.json']['local_compute_node']
            self.assertEqual(local['friend_anchor_reuse_prob'], case['friend_anchor_reuse_prob'])
            self.assertEqual(local['friend_anchor_reuse_window_size'], 8)
        with tempfile.TemporaryDirectory() as tmp:
            bench.plan.write_plan(tmp, [regular, *friends])
            self.assertEqual(bench.plan.read_plan(tmp), [regular, *friends])

    def test_zero_anchor_reuse_keeps_legacy_friend_plan(self):
        settings = dict(bench.run_settings(), bench_names=['ycsb-friend'])
        cases = bench.plan.generate(settings, 3)
        self.assertNotIn('friend_anchor_reuse_prob', cases[0])
        self.assertNotIn('-anchor', cases[0]['directory'])
        settings.pop('friend_anchor_reuse_probs')
        settings.pop('friend_anchor_reuse_window_size')
        self.assertEqual(bench.plan.generate(settings, 3), cases)
        with tempfile.TemporaryDirectory() as tmp:
            bench.plan.write_plan(tmp, cases)
            self.assertEqual(bench.fingerprint(bench.plan.read_plan(tmp)), bench.fingerprint(cases))

    def test_invalid_anchor_reuse_plans(self):
        settings = dict(bench.run_settings(), bench_names=['ycsb-friend'], friend_anchor_reuse_probs=[.9])
        for probs in ([], [-.01], [1.1], [float('nan')]):
            with self.subTest(probs=probs), self.assertRaises(ValueError):
                bench.plan.generate(dict(settings, friend_anchor_reuse_probs=probs), 3)
        with self.assertRaises(ValueError):
            bench.plan.generate(dict(settings, friend_anchor_reuse_window_size=0), 3)
        with self.assertRaises(ValueError):
            bench.plan.generate(dict(settings, bench_names=['ycsb']), 3)
        settings['config']['ycsb_config.json']['ycsb']['write_owner_count'] = 2
        with self.assertRaisesRegex(ValueError, 'write_owner_count'):
            bench.plan.generate(dict(settings, friend_local_ratios=[0], friend_anchor_reuse_probs=[0]), 3)
        with self.assertRaisesRegex(ValueError, 'write_owner_count'):
            bench.plan.generate(settings, 3)
