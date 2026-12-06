import csv
import contextlib
import io
import json
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

import test_multi_node as bench


class NodeConfigTest(unittest.TestCase):
    def test_python_hosts_determine_node_count(self):
        hosts = ['a', 'b', 'c']
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
                bench, workspace=tmp, compute_server_hostnames=hosts):
            path = Path(tmp, 'config', 'compute_node_config.json')
            path.parent.mkdir()
            for ports, expected in [([30101, 30102, 30103, 30104], [30101, 30102, 30103]),
                                    ([30102, 30101], [30102, 30101, 30103]),
                                    ([], [28688, 28689, 28690])]:
                raw = json.dumps(dict(remote_server_nodes={}, remote_storage_nodes={},
                    remote_compute_nodes=dict(remote_compute_node_port=ports,
                        remote_compute_node_ssh_ports=[2201, 2202, 2203, 2204],
                        remote_compute_node_ssh_usernames=['alice', 'bob'])))
                path.write_text(raw)
                nodes = bench.load_compute_config()['remote_compute_nodes']
                self.assertEqual(nodes['remote_compute_node_ips'], hosts)
                self.assertEqual(nodes['remote_compute_node_port'], expected)
                _, ssh_ports, users, _ = bench.load_compute_server_ssh_config()
                self.assertEqual(ssh_ports, [2201, 2202, 2203])
                self.assertEqual(users, ['alice', 'bob', bench.compute_default_ssh_user])
                self.assertEqual(path.read_text(), raw)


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

    def test_final_node_config_does_not_mutate_plan_or_other_nodes(self):
        configs = dict(self.settings['config'], **{'compute_node_config.json': {'local_compute_node': {}}})
        case = bench.plan.generate(dict(self.settings, id_reuse_probs=[0.9]), 2)[0]
        a = bench.case_configs(configs, case, 'mix', 0)
        b = bench.case_configs(configs, case, '2pc-cornus', 1)
        self.assertEqual(configs['compute_node_config.json']['local_compute_node'], {})
        self.assertEqual(a['compute_node_config.json']['local_compute_node']['machine_id'], 0)
        self.assertEqual(b['compute_node_config.json']['local_compute_node']['txn_system'], 2)
        self.assertEqual(a['ycsb_config.json']['ycsb']['id_reuse_prob'], 0.9)
        self.assertEqual(a['ycsb_config.json']['ycsb']['zipf_theta'], 0.6)
        self.assertEqual(configs['ycsb_config.json']['ycsb']['id_reuse_prob'], 0.25)

    def test_only_current_result_is_checked_and_failed_mode_is_excluded(self):
        settings = dict(self.settings, bench_names=['ycsb'], modes=['mix', 'lazy', '2pc-cornus'],
                        source_fingerprint='test', storage_final_replay='snapshot',
                        storage_prewarm_replay='overlap')
        def execute(root, case, mode, settings, fingerprint):
            return {}, {'source': mode, 'tps': 123}
        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            root = Path(tmp) / 'new'
            stack.enter_context(patch.multiple(bench, run_settings=lambda: settings.copy(),
                use_isolated_workspace=False, load_ssh_dependency=lambda: None,
                bootstrap_cluster=lambda: None, run_case_mode=execute, compute_server_hostnames=['host'],
                compute_server_ports=[22], compute_server_usernames=['test'], compute_server_passwords=['']))
            checks = stack.enter_context(patch.object(bench.plan, 'complete', side_effect=[True, True, False]))
            stack.enter_context(patch('tools.benchmark.report.build_report', side_effect=AssertionError))
            with self.assertRaisesRegex(RuntimeError, 'incomplete'):
                bench.main(['--result-dir', str(root)])
            self.assertEqual([call.args[2] for call in checks.call_args_list], settings['modes'])
            with (root / 'comparison.csv').open() as f:
                self.assertEqual([r['source'] for r in csv.DictReader(f)], ['lazy', 'mix'])
            with (root / 'case_status.tsv').open() as f:
                self.assertEqual([r['status'] for r in csv.DictReader(f, delimiter='\t')],
                                 ['complete', 'complete', 'failed'])
            with self.assertRaises(FileExistsError):
                bench.main(['--result-dir', str(root)])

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
