"""Check a Hybrid result's three phase directories against the original transaction stream."""
import argparse
import csv
from itertools import zip_longest
from pathlib import Path


EXEC = ("locate_record write_acquire check_record update_record undo release_page remote_access "
        "read_acquire parallel_fetch_wait other row_copy read_visibility old_writer write_lock "
        "write_conflict_check rule_lookup").split()
FETCH = ("ready_count ready_ns permission_count permission_ns local_lock_ns manager_local_count "
         "manager_local_ns rpc_count rpc_ns push_count push_ns pending_count pending_ns log_wait_ns").split()
HEADER = (["home", "txn", "execute_ns"] + [name + "_ns" for name in EXEC]
          + [side + name for side in ("read_", "write_") for name in FETCH])


def check(phase, disabled):
    detail = phase / "execution_parts.tsv"
    txns = phase / "transactions.tsv"
    if not txns.is_file():
        raise FileNotFoundError(txns)
    if disabled:
        if detail.exists():
            raise ValueError(f"unexpected diagnostic file {detail}")
        return
    with txns.open() as a, detail.open() as b:
        tx = csv.reader(a, delimiter="\t")
        counters = csv.reader(b, delimiter="\t")
        names = next(tx)
        positions = [names.index(key) for key in HEADER[:3]]
        if next(counters) != HEADER:
            raise ValueError(f"invalid diagnostic header in {detail}")
        # values starts at execute_ns; resolve column offsets once per input.
        part_end = len(EXEC) + 1
        blocks = [(part_end + i * len(FETCH), 1 + EXEC.index(side + "_acquire"))
                  for i, side in enumerate(("read", "write"))]
        n = 0
        for n, (row, fields) in enumerate(zip_longest(tx, counters), 1):
            if (row is None or fields is None or len(fields) != len(HEADER)
                    or fields[:3] != [row[i] for i in positions]):
                raise ValueError(f"{detail} row {n} does not match transaction")
            values = list(map(int, fields[2:]))
            if min(values) < 0 or sum(values[1:part_end]) != values[0]:
                raise ValueError(f"{detail} row {n} does not add up")
            for start, acquire in blocks:
                (_, ready, count, granted, lock, local_n, local, rpc_n, rpc,
                 push_n, push, pending_n, pending, _) = values[start:start + len(FETCH)]
                # Log wait is nested in push/pending. Upgrades can complete without a push.
                if (ready + granted > values[acquire] or local_n + rpc_n != count
                        or push_n + pending_n > count or lock + local + rpc + push + pending > granted):
                    raise ValueError(f"invalid page permission subtotals in {detail} row {n}")
        if not n:
            raise ValueError(f"empty collection in {phase}")
        print(phase, n, "transactions checked")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="directory containing baseline, calibration and optimized")
    parser.add_argument("--disabled", action="store_true", help="verify diagnostics are absent")
    args = parser.parse_args()
    for name in ("baseline", "calibration", "optimized"):
        check(args.root / name, args.disabled)
