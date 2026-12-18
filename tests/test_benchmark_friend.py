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
                self.assertIsNone(case['local_ratio'])
                self.assertNotIn('-lr', case['directory'])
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
                    config = files[base + '_config.json'][base]
                    self.assertEqual(config['zipf_theta'], .8)
                    if base in bench.ID_REUSE_WORKLOADS:
                        self.assertEqual(config['id_reuse_prob'], 0)

    def test_locality_sweep_only_applies_to_regular_workloads(self):
        settings = dict(bench.run_settings(), bench_names=['ycsb', 'ycsb-friend'],
                        local_ratios=[0, .5, 1], write_txn_ratios=[.9], id_reuse_probs=[0],
                        affinity_txn_ratios=[0, .8], thread_num=8, friend_zipfian_theta=[.95])
        cases = bench.plan.generate(settings, 3)
        self.assertEqual([c['local_ratio'] for c in cases], [0, .5, 1, None, None])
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
