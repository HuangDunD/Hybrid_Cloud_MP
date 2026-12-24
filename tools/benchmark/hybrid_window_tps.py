"""Read original Hybrid exports without changing them. Write node-window TPS to stdout."""
import argparse
import csv
import json
import sys
from pathlib import Path


def window_rates(directory, phase, node_count=None):
    """Return per-Home counts and measured durations for a completed phase."""
    durations = {}
    epochs = set()
    finished = set()
    with (directory / 'nodes.tsv').open(encoding='utf-8-sig', newline='') as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            node = int(row['node'])
            epoch = int(row['hybrid_collect_epoch_id'])
            epochs.add(epoch)
            start, stop = int(row['start_ns']), int(row['stop_ns'])
            if node < 0 or not 0 < start < stop or node in finished:
                raise ValueError(f'{directory} invalid timing or trailing rows for node {node}')
            if durations.setdefault(node, (start, stop)) != (start, stop):
                raise ValueError(f'{directory} inconsistent clock values for node {node}')
            if row['done'] == '1':
                if int(row['pending']):
                    raise ValueError(f'{directory} unfinished transactions on node {node}')
                finished.add(node)
    if not finished or len(epochs) != 1 or finished != set(durations):
        raise ValueError(f'{directory} incomplete or mixed collection epochs')
    if finished != set(range(node_count if node_count is not None else len(durations))):
        raise ValueError(f'{directory} unexpected node set')
    epoch = str(epochs.pop())
    attempts = dict.fromkeys(finished, 0)
    commits = attempts.copy()
    with (directory / 'transactions.tsv').open(encoding='utf-8-sig', newline='') as stream:
        rows = csv.reader(stream, delimiter='\t')
        header = next(rows)
        e, h, c, done, version = [header.index(key) for key in
                                 ('hybrid_collect_epoch_id', 'home', 'committed', 'complete', 'rule_version')]
        for row in rows:
            node = int(row[h])
            if (row[e] != epoch or node not in finished or row[version] != phase['rule_version']
                    or row[c] not in ('0', '1') or row[done] != '1'):
                raise ValueError(f'{directory} inconsistent transaction at line {rows.line_num}')
            attempts[node] += 1
            commits[node] += int(row[c])
    if sum(attempts.values()) != int(phase['attempts']) or sum(commits.values()) != int(phase['commits']):
        raise ValueError(f'{directory} transaction counts disagree with phases.tsv')
    for node in sorted(finished):
        start, stop = durations[node]
        seconds = (stop - start) / 1e9
        yield dict(node=node, seconds=seconds, attempts=attempts[node], commits=commits[node],
                   tps=commits[node] / seconds)


def phase_rates(path):
    directory = path if (path / 'phases.tsv').is_file() else path / 'hybrid'
    request = directory / 'request.json'
    settings = json.loads(request.read_text(encoding='utf-8-sig')) if request.is_file() else {}
    count = settings.get('node_count')
    with (directory / 'phases.tsv').open(encoding='utf-8-sig', newline='') as stream:
        phases = list(csv.DictReader(stream, delimiter='\t'))
    expected = ['baseline', 'calibration']
    if settings.get('feedback_seconds'):
        expected.append('feedback')
    if not settings.get('train_only'):
        expected.append('optimized')
    if [p['phase'] for p in phases] != expected:
        raise ValueError(f'{directory} missing or unexpected Hybrid phase')
    for phase in phases:
        nodes = list(window_rates(directory / phase['phase'], phase, count))
        target = float(phase['seconds'])
        if not target > 0:
            raise ValueError(f'{directory} invalid configured duration')
        yield dict(directory=str(directory), phase=phase['phase'], configured_seconds=target,
                   attempts=int(phase['attempts']), commits=int(phase['commits']),
                   nominal_tps=int(phase['commits']) / target,
                   sum_node_window_tps=sum(n['tps'] for n in nodes),
                   min_node_seconds=min(n['seconds'] for n in nodes),
                   max_node_seconds=max(n['seconds'] for n in nodes))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', nargs='+', type=Path, help='directory with phases.tsv or hybrid/phases.tsv')
    args = parser.parse_args()
    writer = None
    for path in args.directory:
        rows = list(phase_rates(path))
        if writer is None:
            writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator='\n')
            writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
