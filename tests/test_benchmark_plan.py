import csv
import contextlib
import io
import json
import tempfile
import unittest
from unittest.mock import Mock, call, patch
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


class PaymentPlanTest(unittest.TestCase):
    def test_payment_defaults_and_replay(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            root = Path(tmp, 'plan')
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'smallbank-payment',
                        '--threads', '8', '--modes', 'lazy', 'hybrid', '2pc-cornus'])
            saved = json.loads((root / 'config.json').read_text())
            case, = bench.plan.read_plan(root)
            self.assertEqual(bench.plan.generate(saved, 3), [case])
            self.assertEqual(saved['plan_fingerprint'], bench.fingerprint([case]))
            self.assertEqual((case['local_ratio'], case['write_txn_ratio'], case['id_reuse_prob']), (1, 1, 0))
            self.assertEqual((case['access_pattern'], case['pattern_value']), ('theta', 0.6))
            self.assertEqual(bench.base_workload(case['workload']), 'smallbank')
            for mode, executable in [('lazy', 'lazy'), ('hybrid', 'mix'), ('2pc-cornus', '2pc')]:
                self.assertEqual(bench.compute_args(case, mode, 2), f'smallbank {executable} 8 1.0 1.0 2')
                node = bench.case_configs(saved['config'], case, mode, 2)['smallbank_config.json']['smallbank']
                self.assertEqual((node['payment_only'], node['use_zipfian'], node['zipf_theta'],
                                  node['id_reuse_prob']), (1, 1, .6, 0))
                storage = bench.case_configs(saved['config'], case, mode, None)
                self.assertEqual(storage['smallbank_config.json'], saved['config']['smallbank_config.json'])
            self.assertNotIn('payment_only', saved['config']['smallbank_config.json']['smallbank'])
            for changes in [dict(write_txn_ratio=.5), dict(local_ratio=.5), dict(access_pattern='txhot'),
                            dict(id_reuse_prob=.5)]:
                bad = dict(case, **changes)
                bad['directory'] = bench.plan.case_name(bad)
                with self.assertRaisesRegex(ValueError, 'SmallBank payment'):
                    bench.plan.validate([bad])

    def test_payment_sweep_is_independent_of_smallbank_and_friend(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'local_ratios', [.4, .7]):
            root = Path(tmp, 'mixed')
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads',
                        'smallbank-payment', 'smallbank', 'smallbank-friend', '--smallbank-accounts', '12345',
                        '--zipf-theta', '0', '.95', '0', '--friend-zipf-theta', '.8',
                        '--write-txn-ratios', '.3', '.7', '--id-reuse-probs', '0', '.4'])
            saved = json.loads((root / 'config.json').read_text())
            cases = bench.plan.read_plan(root)
            self.assertEqual(len(cases), 2 + 16 + 2)
            self.assertEqual([c['pattern_value'] for c in cases[:2]], [0, .95])
            self.assertEqual({c['pattern_value'] for c in cases[2:-2]}, {0, .95})
            self.assertEqual({c['pattern_value'] for c in cases[-2:]}, {.8})
            for c in cases:
                bank = bench.case_configs(saved['config'], c, 'lazy', 0)['smallbank_config.json']['smallbank']
                self.assertEqual(bank['num_accounts'], 12345)
                if c['workload'] == 'smallbank-payment':
                    self.assertEqual((c['write_txn_ratio'], c['local_ratio'], bank['id_reuse_prob']), (1, 1, 0))
                else:
                    self.assertNotIn('payment_only', bank)
                    self.assertIn(c['write_txn_ratio'], [.3, .7])
            self.assertEqual({c['id_reuse_prob'] for c in cases[2:-2]}, {0, .4})

    def test_payment_invalid_accounts_and_skew(self):
        for nodes, accounts in [(1, 1), (3, 2)]:
            with patch.object(bench, 'compute_server_hostnames', ['node'] * nodes):
                with self.assertRaisesRegex(ValueError, 'SmallBank payment'):
                    bench.main(['--dry-run', '--workloads', 'smallbank-payment', '--smallbank-accounts', str(accounts)])
        for value in ['-1', 'nan', 'inf']:
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                bench.parse_options(['--zipf-theta', value])

    def test_payment_collects_each_workers_sample(self):
        client = Mock()
        sftp = client.open_sftp.return_value
        bank = dict(payment_only=1, use_zipfian=1, zipf_theta=.8, id_reuse_prob=0, id_reuse_window_size=64)
        sftp.open.side_effect = [io.StringIO('{}'), io.StringIO(json.dumps({'smallbank': bank}))]
        header = dict(bench_name='smallbank-payment', thread_num=2, zipf_theta=.8,
                      id_reuse_prob=0, id_reuse_window_size=64)
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'sftp_get'), patch.object(bench, 'read_kv', return_value={}):
            bench.fetch_node_results(client, 1, tmp, '/build', header)
            names = [f'smallbank_payment_sample_{lane}.tsv' for lane in range(2)]
            self.assertEqual(sftp.get.call_args_list, [
                call('/build/compute_server/' + name, str(Path(tmp, 'node1', name))) for name in names])


class ChatPlanTest(unittest.TestCase):
    def test_standalone_chat_and_mixed_report(self):
        def execute(root, case, mode, settings, fingerprint):
            row = {'source': case['workload']}
            if case['workload'] == bench.CHAT_WORKLOAD:
                row['chat_active_users'] = case['chat_active_users']
            return {}, row

        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            stack.enter_context(patch.multiple(bench, use_isolated_workspace=False,
                load_ssh_dependency=lambda: None, bootstrap_cluster=lambda: None, run_case_mode=execute,
                compute_server_hostnames=['host'], compute_server_ports=[22],
                compute_server_usernames=['test'], compute_server_passwords=['']))
            stack.enter_context(patch.object(bench.plan, 'complete', return_value=True))
            options = ['--run-mode', 'time', '--write-txn-ratios', '0.5', '--modes', 'lazy',
                       '--friend-zipf-theta', '0.8', '--affinity-txn-ratios', '0.9']
            standalone = Path(tmp, 'chat')
            bench.main(['--plan-only', '--result-dir', str(standalone),
                        '--workloads', 'ycsb-friend-chat', *options])
            self.assertEqual(bench.plan.read_plan(standalone)[0]['chat_session_ms'], 1000)
            combined = Path(tmp, 'combined')
            bench.main(['--result-dir', str(combined),
                        '--workloads', 'ycsb-friend', 'ycsb-friend-chat', *options])
            with (combined / 'comparison.csv').open() as f:
                self.assertEqual([row['chat_active_users'] for row in csv.DictReader(f)], ['', '1+3'])

    def test_separate_friend_and_chat_configs(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a','b','c']):
            root = Path(tmp, 'combined')
            bench.main(['--plan-only', '--result-dir', str(root), '--run-mode', 'time',
                        '--workloads', 'ycsb-friend', 'ycsb-friend-chat', '--write-txn-ratios', '0.5',
                        '--friend-zipf-theta', '0.8', '--friend-local-ratios', '0.5',
                        '--affinity-txn-ratios', '0.9', '--chat-session-ms', '250',
                        '--chat-active-users', '3', '1', '--friend-workload-seed', '123'])
            saved = json.loads((root / 'config.json').read_text())
            old, chat = bench.plan.read_plan(root)
            self.assertEqual((chat['chat_session_ms'], chat['chat_active_users']), (250, '1+3'))
            for mode in ('lazy','hybrid','2pc-cornus'):
                y = bench.case_configs(saved['config'], chat, mode, 0)['ycsb_config.json']['ycsb']
                self.assertEqual((y['chat_active_users'], y['chat_session_ms']), ([1,3],250))
                self.assertEqual((y['id_reuse_prob'], y['use_zipfian']), (0,1))
                self.assertEqual(bench.compute_args(chat,mode,0), bench.compute_args(old,mode,0))
                other = bench.case_configs(saved['config'], old, mode, 0)['ycsb_config.json']['ycsb']
                self.assertNotIn('chat_session_ms',other)

    def test_stable_chat_is_a_separate_workload(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a','b','c']):
            args = ['--plan-only', '--run-mode', 'time', '--write-txn-ratios', '0.5',
                    '--friend-zipf-theta', '0.8', '--friend-local-ratios', '0.5',
                    '--affinity-txn-ratios', '0.9', '--friend-anchor-reuse-probs', '0']
            root = Path(tmp, 'both')
            bench.main(['--result-dir', str(root), '--workloads', 'ycsb-friend-chat',
                        'ycsb-friend-chat-stable', *args])
            old, stable = bench.plan.read_plan(root)
            self.assertNotEqual(old['directory'], stable['directory'])
            saved = json.loads((root/'config.json').read_text())
            for mode in ('hybrid','lazy','2pc-cornus'):
                self.assertEqual(bench.compute_args(old,mode,1),bench.compute_args(stable,mode,1))
                for case, flag in [(old,0),(stable,1)]:
                    y = bench.case_configs(saved['config'],case,mode,1)['ycsb_config.json']['ycsb']
                    self.assertEqual(y.get('chat_stable',0),flag)
                    self.assertEqual(y['chat_active_users'],[1,3])
            with self.assertRaises(ValueError):
                bench.main(['--result-dir', str(Path(tmp,'bad')), '--workloads', 'ycsb-friend-chat-stable',
                            '--chat-active-users','2',*args])

    def test_bad_chat_options(self):
        with tempfile.TemporaryDirectory() as tmp:
            for i,args in enumerate([['--chat-active-users','3','3'], ['--chat-session-ms','0'],
                                     ['--friend-anchor-reuse-probs','0.5'], ['--friend-global-anchors'],
                                     ['--write-txn-ratios','0'], ['--run-mode','count']]):
                with self.assertRaises(ValueError):
                    bench.main(['--plan-only','--result-dir',str(Path(tmp,str(i))),
                                '--workloads','ycsb-friend-chat','--run-mode','time'] + args)


class HandoffPlanTest(unittest.TestCase):
    def test_handoff_config_and_fingerprint(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            fingerprints = set()
            for i, (pct, bank, shuffle) in enumerate([(0, 0, False), (100, 0, False), (100, 1, False), (100, 1, True)]):
                root = Path(tmp, str(i))
                bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb',
                            '--run-mode', 'time', '--write-txn-ratios', '0.5', '--ycsb-shared-percent', str(pct),
                            '--ycsb-page-bank', str(bank)] + (['--ycsb-shuffle'] if shuffle else []))
                saved = json.loads((root / 'config.json').read_text())
                fingerprints.add(saved['run_fingerprint'])
                case, = bench.plan.read_plan(root)
                self.assertEqual((case['access_pattern'], case['pattern_value']), ('handoff', pct))
                for node in (0, 1, 2):
                    files = bench.case_configs(saved['config'], case, 'hybrid', node)
                    y = files['ycsb_config.json']['ycsb']
                    self.assertEqual((y['handoff_shared_percent'], y['handoff_page_bank'], y['handoff_shuffle']),
                                     (pct, bank, int(shuffle)))
                    self.assertEqual(y['id_reuse_prob'], 0)
                    self.assertEqual(y['use_zipfian'], 0)
                    self.assertTrue(0 < y['TX_HOT'] < 100)
            self.assertEqual(len(fingerprints), 4)

    def test_invalid_combinations(self):
        with patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            for args in [['--workloads', 'ycsb-friend'], ['--workloads', 'ycsb', '--run-mode', 'count'],
                         ['--workloads', 'ycsb', '--write-txn-ratios', '0.3', '--ycsb-swap-writes', '2'],
                         ['--workloads', 'ycsb', '--write-txn-ratios', '0.55']]:
                with self.assertRaises(ValueError):
                    bench.main(['--dry-run', '--ycsb-shared-percent', '50', *args])
        with contextlib.redirect_stderr(io.StringIO()):
            for args in [['--ycsb-shuffle'], ['--ycsb-shared-percent', '50', '--id-reuse-probs', '0.9'],
                         ['--ycsb-independent'], ['--ycsb-shared-percent', '50', '--ycsb-shuffle', '--ycsb-independent'],
                         ['--ycsb-shared-percent', '100', '--ycsb-swap-writes', '1']]:
                with self.assertRaises(SystemExit):
                    bench.parse_options(args)

    def test_swapped_writes(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'compute_server_hostnames', ['a', 'b', 'c']):
            root = Path(tmp, 'mixed')
            bench.main(['--plan-only', '--result-dir', str(root), '--workloads', 'ycsb', '--run-mode', 'time',
                        '--write-txn-ratios', '0.5', '--ycsb-shared-percent', '50', '--ycsb-swap-writes', '2',
                        '--ycsb-independent'])
            cfg = json.loads((root / 'config.json').read_text())['config']
            case, = bench.plan.read_plan(root)
            for mode in ('lazy', '2pc-cornus', 'hybrid'):
                files = bench.case_configs(cfg, case, mode, 1)
                self.assertEqual(files['ycsb_config.json']['ycsb']['handoff_swap_writes'], 2)
                self.assertEqual(files['ycsb_config.json']['ycsb']['handoff_independent'], 1)


class HybridCalibrationTest(unittest.TestCase):
    def test_cli_selects_hybrid_without_editing_script(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bench, 'modes', ['2pc-cornus']):
            root = Path(tmp, 'plan')
            bench.main(['--plan-only', '--result-dir', str(root), '--modes', 'hybrid',
                        '--run-seconds', '60', '--calibration-pages', 'hot', '--calibration-home'])
            self.assertEqual(bench.modes, ['2pc-cornus'])
            self.assertEqual(bench.plan.read_plan(root)[0]['modes'], ['hybrid'])
            saved = json.loads((root / 'config.json').read_text())
            pipeline = saved['config']['compute_node_config.json']['hybrid_pipeline']
            self.assertTrue(pipeline['calibration_hot_pages'] and pipeline['calibration_home'])
            self.assertEqual(pipeline['min_home_samples'], 100)

    def test_cli_plan_and_node_configs(self):
        def plan(*flags):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp, 'plan')
                bench.main(['--plan-only', '--result-dir', str(root), *flags])
                saved = json.loads((root / 'config.json').read_text())
                case = bench.plan.read_plan(root)[0]
                pipeline = saved['config']['compute_node_config.json']['hybrid_pipeline']
                for node in (None, 0):
                    files = bench.case_configs(saved['config'], case, 'hybrid', node)
                    self.assertEqual(files['compute_node_config.json']['hybrid_pipeline'], pipeline)
                return pipeline, saved['run_fingerprint']

        defaults = bench.hybrid_options.copy()
        with patch.object(bench, 'modes', ['hybrid']):
            original, old_id = plan()
            self.assertEqual(original['random_fraction'], 0.5)
            self.assertTrue(original['exclude_storage_fetch'])
            self.assertTrue(original['fix_all_page_keys'])
            self.assertNotIn('validate_fusion', original)
            feedback, feedback_id = plan('--feedback-seconds', '10', '--feedback-min-samples', '100')
            self.assertEqual(feedback, dict(original, feedback_seconds=10, feedback_min_samples=100))
            self.assertNotEqual(feedback_id, old_id)
            for args in (['--feedback-seconds', '0'], ['--feedback-seconds', '3601'],
                         ['--feedback-min-samples', '100'],
                         ['--feedback-seconds', '10', '--feedback-min-samples', '0']):
                with self.assertRaises(SystemExit):
                    bench.parse_options(args)
            checked, checked_id = plan('--validate-fusion')
            self.assertEqual(checked, dict(original, validate_fusion=True))
            self.assertNotEqual(checked_id, old_id)
            self.assertFalse(plan('--no-validate-fusion')[0]['validate_fusion'])
            self.assertEqual(plan('--exclude-storage-fetch', '--fix-all-page-keys'), (original, old_id))
            variants = set()
            for exclude in (False, True):
                for fix in (False, True):
                    flags = ['--baseline-seconds', '10', '--calibration-seconds', '10',
                             '--evaluation-seconds', '20']
                    if not exclude:
                        flags.append('--no-exclude-storage-fetch')
                    if not fix:
                        flags.append('--no-fix-all-page-keys')
                    variant, run_id = plan(*flags)
                    self.assertEqual(variant, dict(original, baseline_seconds=10, calibration_seconds=10,
                                                   evaluation_seconds=20, exclude_storage_fetch=exclude,
                                                   fix_all_page_keys=fix))
                    variants.add(run_id)
            self.assertEqual(len(variants), 4)
            self.assertFalse({'calibration_hot_pages', 'calibration_home', 'min_home_samples'} & original.keys())
            self.assertEqual(dict(original, calibration_hot_pages=False, calibration_home=False,
                                  min_home_samples=100), defaults)
            self.assertEqual(plan('--calibration-pages', 'weighted_random', '--random-fraction', '0.5',
                                  '--min-home-samples', '100'), (original, old_id))
            expanded, expanded_id = plan('--search-pages', '8192')
            self.assertEqual(expanded, dict(original, search_pages=8192))
            self.assertEqual(expanded['candidate_pages'], 1000)
            self.assertNotEqual(expanded_id, old_id)
            timed, timed_id = plan('--search-pages', '8192', '--evaluation-seconds', '10',
                                   '--calibration-pages', 'hot', '--calibration-home')
            self.assertEqual(timed, dict(defaults, search_pages=8192, evaluation_seconds=10,
                                         calibration_hot_pages=True, calibration_home=True))
            self.assertNotEqual(timed_id, expanded_id)
            self.assertEqual(plan('--evaluation-seconds', '5'), (original, old_id))
            full, full_id = plan('--random-fraction', '1')
            self.assertEqual(full, dict(original, random_fraction=1.0))
            self.assertNotEqual(full_id, old_id)
            hot, hot_id = plan('--calibration-pages', 'hot')
            self.assertEqual(hot, dict(defaults, calibration_hot_pages=True))
            self.assertNotEqual(hot_id, old_id)
            self.assertEqual(plan('--calibration-pages', 'hot', '--random-fraction', '0.75'), (hot, hot_id))
            grouped, grouped_id = plan('--calibration-pages', 'grouped')
            self.assertEqual(grouped, dict(hot, calibration_grouped_pages=True))
            self.assertNotEqual(grouped_id, hot_id)
            large, large_id = plan('--calibration-pages', 'grouped', '--candidate-pages', '5000',
                                   '--calibration-group-percent', '95', '--search-pages', '8192')
            self.assertEqual(large, dict(grouped, candidate_pages=5000, calibration_group_percent=95,
                                         search_pages=8192))
            self.assertNotEqual(grouped_id, large_id)
            self.assertEqual(plan('--calibration-pages', 'grouped', '--random-fraction', '0.75'),
                             (grouped, grouped_id))
            adjusted, adjusted_id = plan('--calibration-pages', 'hot', '--calibration-home',
                                         '--min-home-samples', '25')
            self.assertEqual(adjusted, dict(hot, calibration_home=True, min_home_samples=25))
            self.assertNotEqual(adjusted_id, hot_id)
        self.assertEqual(bench.hybrid_options, defaults)

    def test_legacy_hybrid_snapshot(self):
        settings = bench.run_settings()
        config = settings['config']
        pipeline = config['compute_node_config.json']['hybrid_pipeline']
        for key in ('exclude_storage_fetch', 'fix_all_page_keys'):
            del pipeline[key]
        case = bench.plan.generate(settings, len(bench.compute_server_hostnames))[0]
        for node in (None, 0):
            files = bench.case_configs(config, case, 'hybrid', node)
            self.assertEqual(files['compute_node_config.json']['hybrid_pipeline'],
                             dict(pipeline, exclude_storage_fetch=False, fix_all_page_keys=False))
        self.assertNotIn('exclude_storage_fetch', pipeline)
        self.assertNotIn('fix_all_page_keys', pipeline)

    def test_friend_worker_seed_preserves_graph_and_changes_fingerprint(self):
        ids = set()
        for seed in (0, 4294967295):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp, 'plan')
                bench.main(['--plan-only', '--workloads', 'ycsb-friend', '--result-dir', str(root),
                            '--friend-workload-seed', str(seed), '--friend-seed', '42'])
                saved = json.loads((root / 'config.json').read_text())
                case = bench.plan.read_plan(root)[0]
                ids.add(saved['run_fingerprint'])
                files = bench.case_configs(saved['config'], case, case['modes'][0], 0)
                local = files['compute_node_config.json']['local_compute_node']
                self.assertEqual(local['friend_workload_seed'], seed)
                self.assertEqual(local['friend_seed'], 42)
        self.assertEqual(len(ids), 2)

    def test_invalid_calibration_options(self):
        for flags in (['--calibration-group-percent', '95'],
                      ['--calibration-pages', 'grouped', '--calibration-group-percent', '101'],
                      ['--calibration-pages', 'grouped', '--calibration-group-percent', '0']):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                bench.parse_options(flags)
        for option, values in [('--friend-workload-seed', ['-1', '4294967296', '1.5']),
                               ('--candidate-pages', ['0', '8193', '1.5']),
                               ('--search-pages', ['-1', '0', '8193', '1.5']),
                               ('--baseline-seconds', ['0', '3601', '1.5']),
                               ('--calibration-seconds', ['0', '3601', '1.5']),
                               ('--evaluation-seconds', ['0', '3601', '1.5']),
                               ('--calibration-pages', ['unknown']),
                               ('--random-fraction', ['0', '-0.1', '1.01', 'nan', 'inf']),
                               ('--min-home-samples', ['0', '-1', '0.5', str(2**64)])]:
            for value in values:
                with self.subTest(option=option, value=value), contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit):
                        bench.parse_options([option, value])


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
