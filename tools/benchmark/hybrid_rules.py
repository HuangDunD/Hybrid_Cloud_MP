"""Portable Hybrid placements. Training diagnostics stay in the original run."""
import csv
import json
import math
from pathlib import Path

from tools.benchmark.report import atomic_json, fingerprint


RULE_FILE = 'hybrid_rules.json'


def context(case, files, dataset):
    """Bind routes to workload and physical layout, independent of timing and search budgets."""
    compute = files['compute_node_config.json']
    workload = files[dataset + '_config.json'][dataset]
    parameters = {k: v for k, v in case.items() if k not in
                  ('case_id', 'directory', 'modes', 'run_mode', 'run_seconds', 'prewarm_seconds', 'attempts')}
    return dict(workload=parameters, protocol=compute['hybrid_pipeline']['protocol'],
                node_count=case['nodes'], partition_size=compute.get('partition_size_per_table'),
                random_generate=files['storage_node_config.json']['local_storage_node'].get('random_generate'),
                friend_workload_seed=compute['local_compute_node'].get('friend_workload_seed', 0),
                dataset_sha256=fingerprint({k: v for k, v in workload.items() if k != 'attempted_num'}))


def validate(data, expected):
    if not isinstance(data, dict) or data.get('format') != 'hybrid-rules-v1':
        raise ValueError('Expected a Hybrid rule file generated with --hybrid-train-only')
    if data.get('sha256') != fingerprint({k: v for k, v in data.items() if k != 'sha256'}):
        raise ValueError('Hybrid rule checksum mismatch')
    if any(data.get(k) != v for k, v in expected.items()):
        raise ValueError('Hybrid rules do not match workload, data layout, node count or protocol')
    version = data.get('version')
    if (type(version) is not int or not 0 < version < 2**64
            or type(data.get('fix_all_page_keys')) is not bool or type(data.get('calibration_home')) is not bool):
        raise ValueError('Invalid Hybrid rule version or page policy')
    if (any(type(data.get(k)) not in (int, float) or not math.isfinite(data[k])
            for k in ('search_seconds', 'training_seconds'))
            or not 0 <= data['search_seconds'] <= data['training_seconds']):
        raise ValueError('Invalid Hybrid training time')
    for name, minimum, limit in [('pages', 1, 2**31), ('keys', 0, 2**64)]:
        rows = data.get(name)
        count = data.get('selected_' + name)
        if not isinstance(rows, list) or type(count) is not int or len(rows) != count:
            raise ValueError(f'Incomplete Hybrid {name}')
        seen = set()
        for row in rows:
            if (not isinstance(row, list) or len(row) != 3 or any(type(x) is not int for x in row)
                    or not 0 <= row[0] < 2**31 or not minimum <= row[1] < limit
                    or not 0 <= row[2] < expected['node_count']):
                raise ValueError(f'Invalid Hybrid {name} row')
            identity = tuple(row[:2])
            if identity in seen:
                raise ValueError(f'Duplicate Hybrid {name} row')
            seen.add(identity)
    if bool(data['pages']) != bool(data['keys']) or len(data['keys']) < len(data['pages']):
        raise ValueError('Inconsistent Hybrid page and key counts')
    return data


def _rows(path, fields):
    with path.open() as stream:
        reader = csv.reader(stream, delimiter='\t')
        if next(reader, None) != fields:
            raise ValueError(f'Incorrect Hybrid header in {path}')
        for row in reader:
            if len(row) != len(fields) or not all(s.isascii() and s.isdecimal() for s in row):
                raise ValueError(f'Incorrect Hybrid row in {path}')
            yield list(map(int, row))


def export(directory, expected):
    directory = Path(directory)
    hybrid = directory / 'hybrid'
    reply = json.loads((directory / 'hybrid_reply.json').read_text())
    request = json.loads((hybrid / 'request.json').read_text())
    version = int(reply['rule_version'])  # protobuf encodes uint64 as a string
    if (reply.get('complete') is not True or request.get('train_only') is not True
            or request['protocol'] != expected['protocol'] or request['node_count'] != expected['node_count']
            or int((hybrid / 'complete').read_text()) != version):
        raise ValueError('Incomplete or incompatible Hybrid training output')
    keys = []
    for v, *row in _rows(hybrid / 'optimized_rules.tsv', ['version', 'table', 'key', 'target']):
        if v != version:
            raise ValueError('Inconsistent Hybrid rule version')
        keys.append(row)
    pages = list(_rows(hybrid / 'optimized_pages.tsv', ['table', 'page', 'target']))
    with (hybrid / 'optimization_timing.tsv').open() as stream:
        search_seconds = float(next(csv.DictReader(stream, delimiter='\t'))['search_seconds'])
    training_seconds = float(reply['training_seconds'])
    data = dict(expected, format='hybrid-rules-v1', version=version, pages=pages, keys=keys,
                selected_pages=reply.get('selected_pages', 0), selected_keys=reply.get('selected_keys', 0),
                fix_all_page_keys=request['fix_all_page_keys'], calibration_home=request['calibration_home'],
                training_seconds=training_seconds, search_seconds=search_seconds)
    data['sha256'] = fingerprint(data)
    validate(data, expected)
    atomic_json(directory / RULE_FILE, data)
    return data


def load(path, contexts):
    """Accept one file or match cases in a training run by content, even if reordered."""
    paths = sorted(path.glob('*/hybrid/' + RULE_FILE)) if path.is_dir() else [path]
    by_context = {}
    for source in paths:
        data = json.loads(source.read_text())
        if not isinstance(data, dict):
            raise ValueError(f'Invalid Hybrid file: {source}')
        key = fingerprint(data.get('workload'))
        if key in by_context:
            raise ValueError(f'Ambiguous Hybrid rules in {path}')
        by_context[key] = data
    result = {}
    for case_id, expected in contexts.items():
        data = by_context.get(fingerprint(expected['workload']))
        if data is None:
            raise ValueError(f'No matching Hybrid rules for workload in case {case_id} at {path}')
        result[case_id] = validate(data, expected)
    return result
