import contextlib
import csv
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import test_multi_node as bench
from tools.benchmark import hybrid_rules, report


class HybridRulesTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.args = ['--workloads', 'pps', '--pps-products', '30', '--pps-items', '24',
                     '--pps-external', '0', '--threads', '8']
        cluster = patch.multiple(bench, compute_server_hostnames=['a', 'b', 'c'],
                                 compute_server_ports=[22] * 3, compute_server_usernames=['user'] * 3,
                                 compute_server_passwords=[''] * 3, remote_server_host='storage')
        cluster.start()
        self.addCleanup(cluster.stop)

    def plan(self, name, *args):
        path = self.root / name
        bench.main([*self.args, *args, '--plan-only', '--result-dir', str(path)])
        settings = json.loads((path / 'config.json').read_text())
        return settings, bench.plan.read_plan(path)[0]

    @staticmethod
    def outputs(path, empty=False):
        hybrid = Path(path, 'hybrid')
        hybrid.mkdir(parents=True)
        reply = dict(complete=True, rule_version='42', training_seconds=51.2)
        if not empty:
            reply.update(selected_pages=1, selected_keys=3)
        bench.atomic_json(Path(path, 'hybrid_reply.json'), reply)
        bench.atomic_json(hybrid / 'request.json', dict(train_only=True, node_count=3, protocol='2pc-cornus',
                                                       fix_all_page_keys=True, calibration_home=False))
        (hybrid / 'complete').write_text('42\n')
        (hybrid / 'optimized_rules.tsv').write_text('version\ttable\tkey\ttarget\n' + (
            '' if empty else ''.join(f'42\t0\t{key}\t2\n' for key in [0, 3, 6])))
        (hybrid / 'optimized_pages.tsv').write_text('table\tpage\ttarget\n' + ('' if empty else '0\t1\t2\n'))
        (hybrid / 'optimization_timing.tsv').write_text('sampling_seconds\tsearch_seconds\n0.1\t0.8\n')

    def test_train_replay_and_freeze(self):
        source, case = self.plan('train', '--hybrid-train-only', '--baseline-seconds', '20',
                                 '--calibration-seconds', '20', '--feedback-seconds', '10', '--run-seconds', '55')
        pipeline = source['config']['compute_node_config.json']['hybrid_pipeline']
        self.assertEqual(case['modes'], ['hybrid'])
        self.assertEqual((pipeline['train_only'], pipeline['evaluation_seconds'], pipeline['feedback_seconds']),
                         (True, 0, 10))
        out = self.root / 'train' / case['directory'] / 'hybrid'
        self.outputs(out)
        data = hybrid_rules.export(out, bench.hybrid_context(source['config'], case))
        self.assertEqual(data['pages'], [[0, 1, 2]])
        self.assertEqual(data['keys'], [[0, 0, 2], [0, 3, 2], [0, 6, 2]])
        saved, replay = self.plan('run', '--hybrid-rules', str(self.root / 'train'),
                                  '--modes', 'lazy', 'hybrid', '2pc-cornus', '--run-seconds', '20')
        self.assertNotEqual(saved['run_fingerprint'], source['run_fingerprint'])
        (out / 'hybrid_rules.json').unlink()
        for mode in replay['modes']:
            for node in (None, 0, 1, 2):
                files = bench.case_configs(saved['config'], replay, mode, node)
                compute = files['compute_node_config.json']
                opts = compute['hybrid_pipeline']
                self.assertEqual(compute['local_compute_node']['benchmark_run_seconds'], 20)
                self.assertEqual(bool(opts.get('load_rules')), mode == 'hybrid')
                self.assertEqual(files.get('hybrid_rules.json'), data if mode == 'hybrid' else None)
                if mode == 'hybrid':
                    self.assertEqual(opts['rule_version'], 42)
                    self.assertTrue(compute['local_compute_node']['hybrid_enabled'])

    def test_corruption_and_wrong_workload(self):
        saved, case = self.plan('train', '--hybrid-train-only')
        expected = bench.hybrid_context(saved['config'], case)
        out = self.root / 'out'
        self.outputs(out)
        data = hybrid_rules.export(out, expected)
        with self.assertRaisesRegex(ValueError, 'checksum'):
            hybrid_rules.validate(dict(data, version=43), expected)
        for field, value in [('node_count', 2), ('protocol', '2pc'), ('dataset_sha256', 'wrong'),
                             ('partition_size', 100)]:
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'do not match'):
                hybrid_rules.validate(data, dict(expected, **{field: value}))
        for bad in [dict(version=0), dict(keys=[]), dict(keys=[[0, 0, 2]] * 3),
                    dict(keys=[[0, 0, 3]] * 3), dict(pages=[[0, -1, 1]])]:
            corrupted = dict(data, **bad)
            del corrupted['sha256']
            corrupted['sha256'] = bench.fingerprint(corrupted)
            with self.assertRaises(ValueError):
                hybrid_rules.validate(corrupted, expected)
        with self.assertRaisesRegex(ValueError, 'matching Hybrid'):
            self.plan('wrong', '--hybrid-rules', str(out / 'hybrid_rules.json'), '--pps-seed', '11')
        for content in ['', 'version\ttable\tkey\ttarget\n', 'version\ttable\tkey\ttarget\n41\t0\t0\t2\n']:
            (out / 'hybrid/optimized_rules.tsv').write_text(content)
            with self.assertRaises(ValueError):
                hybrid_rules.export(out, expected)

    def test_invalid_cli(self):
        for args in [['--hybrid-train-only', '--hybrid-rules', 'file'],
                     ['--hybrid-train-only', '--modes', 'lazy', 'hybrid'],
                     ['--hybrid-rules', 'file', '--feedback-seconds', '10'],
                     ['--hybrid-rules', 'file', '--reuse-wal-files'],
                     ['--min-page-gain-us', '-1'], ['--pps-from-plan', 'file', '--pps-items', '24']]:
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                bench.parse_options(args)
        with self.assertRaisesRegex(ValueError, 'run_seconds'):
            self.plan('short', '--hybrid-train-only', '--run-seconds', '20')

    def test_historical_catalog(self):
        prior, case = self.plan('prior', '--modes', 'hybrid')
        workload = prior['config']['ycsb_config.json']['ycsb']
        workload['point_updates'] = 14
        workload['pps_catalog'][0].reverse()
        source = self.root / 'prior/config.json'
        bench.atomic_json(source, prior)
        self.args = ['--pps-from-plan', str(source)]
        saved, new_case = self.plan('regenerate', '--hybrid-train-only', '--min-page-gain-us', '0.1')
        self.assertEqual(saved['config']['ycsb_config.json']['ycsb'], workload)
        self.assertEqual(saved['config']['compute_node_config.json']['hybrid_pipeline']['min_page_gain_us'], 0.1)
        out = self.root / 'out'
        self.outputs(out, empty=True)
        hybrid_rules.export(out, bench.hybrid_context(saved['config'], new_case))
        workload['pps_catalog'][0].reverse()
        bench.atomic_json(source, prior)
        with self.assertRaisesRegex(ValueError, 'do not match'):
            self.plan('mismatch', '--hybrid-rules', str(out / 'hybrid_rules.json'))

    def test_empty_rule_file_across_two_runs(self):
        # Exercise the actual driver, configuration uploads and reports with no network.
        clients = {}
        for name in ['a', 'b', 'c', 'storage']:
            folder = self.root / name
            folder.mkdir()
            client = clients[name] = MagicMock()
            client.open_sftp.return_value.__enter__.return_value.open.side_effect = (
                lambda path, mode, folder=folder: (folder / Path(path).name).open(mode))
        def start(client, build, args, log, output, **kwargs):
            output.write('ok\n')
            return 0, '', ''
        def node_result(client, idx, directory, build, header):
            replay = Path(directory).is_relative_to(self.root / 'replay')
            loaded = ('hybrid_loaded_version=42\nhybrid_loaded_keys=0\n'
                      if replay and header['system_name'] == 'hybrid' else '')
            Path(directory, f'node{idx}/result.txt').write_text(
                'mvcc_commit_protocol=remote_tso_tit\nycsb_tx0_try_commit=100 99\nbenchmark_run_mode=time\n'
                'benchmark_final_attempts=100\nbenchmark_final_commits=99\nbenchmark_final_aborts=1\n'
                'benchmark_prewarm_seconds=10\nbenchmark_committed_tps=4.95\n'
                f'benchmark_measurement_seconds={20 if replay else 51.2}\n' + loaded)
        def storage(directory, build):
            bench.atomic_text(Path(directory, 'storage/storage_timing_stats.txt'),
                              'storage_prewarm_replay_policy=drain\nstorage_final_replay_policy=snapshot\n')
        def collection(directory, build, mode):
            if mode != 'hybrid':
                return
            self.assertTrue(Path(directory).is_relative_to(self.root / 'train'))
            self.outputs(directory, empty=True)
        with patch.multiple(bench, use_isolated_workspace=False, load_ssh_dependency=MagicMock(),
                bootstrap_cluster=MagicMock(), ssh_client=lambda host, *args: clients[host], ssh_exec=MagicMock(),
                start_remote_services_checked=MagicMock(return_value=True), ensure_compute_killed=MagicMock(),
                remove_remote_compute_outputs=MagicMock(), start_compute_blocking=start, fetch_runtime_logs=MagicMock(),
                monitor_storage_io=lambda *a: contextlib.nullcontext(), check_case_space=MagicMock(),
                fetch_node_results=node_result, fetch_collection_results=collection, fetch_storage_stats=storage,
                require_mvcc_statistics=MagicMock(), cleanup_compute_logs_all_nodes=MagicMock()):
            train = self.root / 'train'
            replay = self.root / 'replay'
            bench.main([*self.args, '--hybrid-train-only', '--result-dir', str(train)])
            self.assertFalse((train / 'comparison.csv').exists())
            with (train / 'training.csv').open() as table:
                trained = next(csv.DictReader(table))
            self.assertNotIn('sum_node_window_tps', trained)
            self.assertEqual(trained['selected_pages'], '0')
            bench.main([*self.args, '--hybrid-rules', trained['source'], '--result-dir', str(replay),
                        '--modes', 'lazy', '2pc-cornus', 'hybrid'])
            for name in clients:
                target = self.root / name
                self.assertEqual(json.loads((target / 'hybrid_rules.json').read_text())['keys'], [])
                config = json.loads((target / 'compute_node_config.json').read_text())
                self.assertTrue(config['hybrid_pipeline']['load_rules'])
            self.assertEqual(bench.start_remote_services_checked.call_count, 4)
            for call in bench.start_remote_services_checked.call_args_list:
                self.assertFalse(call.kwargs['reuse_wal_files'])
        report.write_comparison(replay)
        with (replay / 'comparison.csv').open() as table:
            rows = {row['system_name']: row for row in csv.DictReader(table)}
        self.assertEqual(set(rows), {'lazy', '2pc-cornus', 'hybrid'})
        self.assertEqual(rows['lazy']['hybrid_stage'], '')
        row = rows['hybrid']
        self.assertEqual(row['hybrid_stage'], 'replay')
        self.assertAlmostEqual(float(row['sum_node_window_tps']), 14.85)
        case = bench.plan.read_plan(replay)[0]
        output = bench.plan.result_path(replay, case, 'hybrid')
        node = output / 'node0/result.txt'
        node.write_text(node.read_text().replace('loaded_version=42', 'loaded_version=43'))
        self.assertFalse(bench.plan.complete(replay, case, 'hybrid', bench.plan.manifest(output)['run_fingerprint']))
