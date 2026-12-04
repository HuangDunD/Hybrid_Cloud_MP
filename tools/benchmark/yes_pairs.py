"""Analyze HYBRID_TRACE_YES=1 (little endian, one run per directory).
Usage: python3 tools/benchmark/yes_pairs.py RESULT/CASE/2pc-cornus
All stages are signed ns. No absolute timestamps cross machine clocks.
"""
import collections
import csv
import gzip
import json
from pathlib import Path
import struct
import sys

STAGES = ('dispatch', 'validate', 'install', 'enqueue', 'prev_batch_rpc',
          'queue_other', 'pack', 'storage_write', 'storage_sync', 'storage_other',
          'storage_rpc_residual', 'resume', 'vote_finish', 'prepare_rpc_residual')


def rows(node, name, width, stats):
    assert stats[name+'_dropped'] == stats[name+'_write_error'] == 0
    blob = (node/(name+'.bin')).read_bytes()
    assert len(blob) == stats[name+'_rows'] * 8 * width
    return struct.iter_unpack('<%dQ' % width, blob)


def split(reply, part):
    sent, finish = reply[-2:]
    validate, install, enqueue, queue, prev, pack, rpc, storage, write, sync, resume, vote = part
    assert prev <= queue and write+sync <= storage and max(part) < 2**63
    values = [sent, validate, install, enqueue, prev, queue-prev, pack,
              write, sync, storage-write-sync, rpc-storage, resume, vote]
    # Includes serialization, network, scheduling, trace recording and callback.
    return values + [finish - sum(values)]


def analyze(root):
    transactions = collections.defaultdict(list)
    parts = {}
    expected = collections.Counter()
    for node in sorted(root.glob('node[0-9]*')):
        stats = {}
        for line in (node/'result.txt').read_text().splitlines():
            if line.startswith(('yes_', 'stats_commit_multi_writer_', 'stats_log_detail_prepare_log_')):
                k, v = line.split('=')
                stats[k] = int(v)
        expected.update(stats)
        for r in rows(node, 'yes_replies', 6, stats):
            transactions[r[:2]].append(r)
        for r in rows(node, 'yes_participants', 15, stats):
            assert r[:3] not in parts
            parts[r[:3]] = r[3:]
    prefix = 'stats_commit_multi_writer_'
    n = len(transactions)
    assert n and n == expected[prefix+'count'] == expected[prefix+'prepare_sample_count']
    counters = collections.Counter()
    wal = collections.Counter()
    groups = collections.defaultdict(lambda: [0, [0]*len(STAGES), [0]*len(STAGES)])
    gaps = []
    with gzip.open(root/'yes_pairs.csv.gz', 'wt', compresslevel=1, newline='') as stream:
        out = csv.writer(stream)
        out.writerow(['home','commit_ts','writers','first_node','last_node','first_ns',
                      'last_ns','gap_ns'] + ['delta_'+k+'_ns' for k in STAGES])
        for (home, ts), replies in transactions.items():
            assert all(r[3] == len(replies) for r in replies)
            replies.sort(key=lambda r: (r[-1], r[2]))
            a, b = replies[0], replies[-1]
            times = [split(r, parts.pop(r[:3])) for r in replies]
            for val in times:
                counters['negative_prepare_residual'] += val[-1] < 0
                counters['negative_storage_residual'] += val[10] < 0
                wal['queue_to_rpc_ns'] += sum(val[4:7])
                wal['rpc_ns'] += sum(val[7:11])
                wal['write_ns'] += val[7]
                wal['fdatasync_ns'] += val[8]
                wal['storage_ns'] += sum(val[7:10])
            diff = [y-x for x,y in zip(times[0],times[-1])]
            gap = b[-1]-a[-1]
            assert sum(diff) == gap
            gaps.append(gap)
            counters['first_ns'] += a[-1]
            counters['all_ns'] += b[-1]
            counters['writers'] += len(replies)
            out.writerow([home,ts,len(replies),a[2],b[2],a[-1],b[-1],gap]+diff)
            locality = 'local_first' if a[2]==home else ('local_last' if b[2]==home else 'both_remote')
            bucket = 'gap_under_1ms' if gap < 1000000 else 'gap_at_least_1ms'
            for key in ['all',str(len(replies))+'_writers',locality,'last_node_'+str(b[2]),bucket]:
                g = groups[key]
                g[0] += 1
                for j in range(len(STAGES)):
                    g[1][j] += times[0][j]
                    g[2][j] += times[-1][j]
    assert counters['first_ns']==expected[prefix+'prepare_first_ns']
    assert counters['all_ns']==expected[prefix+'prepare_all_ns']
    assert sum(gaps)==expected[prefix+'prepare_tail_ns']
    wal['count'] = counters['writers']
    for key, value in wal.items():
        assert value == expected['stats_log_detail_prepare_log_'+key], key
    gaps.sort()
    result = dict(count=n, counters=counters, unpaired_participants_including_warmup=len(parts),
                  gap_us={str(p):gaps[round(p*(n-1))]/1000 for p in [.5,.9,.95,.99]},
                  groups={})
    for key,(count,a,b) in groups.items():
        g = result['groups'][key] = dict(count=count)
        for field,values in [('first',a),('last',b),('delta',[y-x for x,y in zip(a,b)])]:
            g[field+'_us'] = {k:round(v/count/1000,4) for k,v in
                             zip(STAGES+('total',),values+[sum(values)])}
    (root/'yes_summary.json').write_text(json.dumps(result,indent=2)+'\n')
    print(n, dict(counters), result['gap_us'], result['groups']['all'])


if __name__ == '__main__':
    analyze(Path(sys.argv[1]))
