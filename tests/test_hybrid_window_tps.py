import csv
import tempfile
import unittest
from pathlib import Path

from tools.benchmark.hybrid_window_tps import phase_rates, window_rates


class WindowRatesTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name) / 'hybrid'
        self.root.mkdir()
        self.phase = dict(phase='baseline', seconds='2', rule_version='44', attempts=6, commits=5)
        self.nodes = ('hybrid_collect_epoch_id\tnode\tstart_ns\tstop_ns\tpending\tdone\n'
                      '23\t0\t100\t3000000100\t1\t0\n'
                      '23\t1\t200\t2000000200\t0\t1\n'
                      '23\t0\t100\t3000000100\t0\t1\n')
        self.txns = ('hybrid_collect_epoch_id\thome\tcommitted\tcomplete\trule_version\n'
                     + '23\t0\t1\t1\t44\n' * 3 + '23\t1\t1\t1\t44\n' * 2 + '23\t0\t0\t1\t44\n')
        (self.root / 'request.json').write_text('{"node_count": 2}')
        with (self.root / 'phases.tsv').open('w', newline='') as f:
            writer = csv.DictWriter(f, self.phase, delimiter='\t')
            writer.writeheader()
            for name in ('baseline', 'calibration', 'optimized'):
                writer.writerow(dict(self.phase, phase=name))
                p = self.root / name
                p.mkdir()
                (p / 'nodes.tsv').write_text(self.nodes)
                (p / 'transactions.tsv').write_text(self.txns)
        self.p = self.root / 'baseline'

    def test_per_node_seconds_and_success_only(self):
        rates = list(phase_rates(self.root.parent))
        self.assertEqual(rates, list(phase_rates(self.root)))
        self.assertEqual(len(rates), 3)
        self.assertEqual(rates[2]['nominal_tps'], 2.5)
        self.assertEqual(rates[2]['sum_node_window_tps'], 2)
        self.assertEqual([r['attempts'] for r in window_rates(self.p, self.phase)], [4, 2])

    def test_training_has_no_evaluation_window(self):
        path = self.root / 'phases.tsv'
        path.write_text('\n'.join(path.read_text().splitlines()[:-1]) + '\n')
        with self.assertRaises(ValueError):
            list(phase_rates(self.root))
        (self.root / 'request.json').write_text('{"node_count": 2, "train_only": true}')
        self.assertEqual([row['phase'] for row in phase_rates(self.root)], ['baseline', 'calibration'])

    def test_reject_bad_timing(self):
        for data in (self.nodes.replace('3000000100', '100'), self.nodes.replace('23\t1', '99\t1'),
                     self.nodes.replace('\t0\t1\n', '\t0\t0\n'),
                     self.nodes.replace('3000000100', '1000000100', 1)):
            (self.p / 'nodes.tsv').write_text(data)
            with self.assertRaises(ValueError):
                list(phase_rates(self.root))

    def test_feedback_requires_a_separate_complete_window(self):
        (self.root / 'request.json').write_text('{"node_count": 2, "feedback_seconds": 2}')
        with self.assertRaises(ValueError):
            list(phase_rates(self.root))
        feedback = self.root / 'feedback'
        feedback.mkdir()
        (feedback / 'nodes.tsv').write_text(self.nodes)
        (feedback / 'transactions.tsv').write_text(self.txns)
        path = self.root / 'phases.tsv'
        rows = path.read_text().splitlines()
        rows.insert(-1, rows[-1].replace('optimized', 'feedback'))
        path.write_text('\n'.join(rows) + '\n')
        rates = list(phase_rates(self.root))
        self.assertEqual([r['phase'] for r in rates], ['baseline', 'calibration', 'feedback', 'optimized'])
        self.assertEqual(rates[-1]['sum_node_window_tps'], 2)

    def test_reject_mixed_or_truncated_transaction_logs(self):
        for data in (self.txns.replace('44', '55', 1), self.txns.replace('23', '22', 1),
                     self.txns.replace('23\t0', '23\t2', 1), self.txns.replace('\t1\t44', '\t0\t44', 1),
                     self.txns + '23\t0\t0\t1\t44\n'):
            (self.p / 'transactions.tsv').write_text(data)
            with self.assertRaises(ValueError):
                list(window_rates(self.p, self.phase))
