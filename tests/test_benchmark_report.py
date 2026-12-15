import json
import tempfile
import unittest
from pathlib import Path

from tools.benchmark.report import CREATE_PARTS, create_breakdown, APPEND_PARTS, APPEND_PATHS, mvcc_timing_report, write_stats


def rows(report, section):
    result = {}
    for line in report.splitlines():
        cells = [cell.strip() for cell in line.split("|")]
        if cells[0] == section:
            result[cells[1]] = cells[2:]
    return result


class MvccReportTest(unittest.TestCase):
    def test_commit_ts_push_counts_retries_per_writer(self):
        nodes = [
            dict(tso_commit_rpc_count=6, tso_commit_retry_count=2, tit_push_bypass_count=8),
            dict(tso_commit_rpc_count=7, tso_commit_retry_count=1, tit_push_bypass_count=4),
        ]
        text, stats = mvcc_timing_report(nodes, {}, 20)
        self.assertEqual(stats["tit_push_bypass_count"], 12)
        self.assertEqual(stats["tso_commit_retry_count"], 3)
        self.assertEqual(stats["tso_commit_retry_pct"], 30)
        self.assertIn("mvcc_commit_ts_push", text)
        _, idle = mvcc_timing_report([dict(tso_commit_rpc_count=0, tso_commit_retry_count=0)], {}, 1)
        self.assertIsNone(idle["tso_commit_retry_pct"])
        old, legacy = mvcc_timing_report([dict(tso_commit_rpc_count=4)], {}, 5)
        self.assertNotIn("mvcc_commit_ts_push", old)
        self.assertIsNone(legacy["tso_commit_retry_count"])

    def report(self, nodes, expected, mode="lazy"):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            for idx, values in enumerate(nodes):
                node = case / f"node{idx}"
                node.mkdir()
                (node / "result.txt").write_text("".join(f"{k}={v}\n" for k, v in values.items()))
            write_stats(case, {"node_count": expected, "system_name": mode})
            return (case / "stats.log").read_text()

    def test_permission_request_denominators_and_conditional_fetch_rows(self):
        node = dict(Test_try_commit="10 9", stats_commit_read_only_count=0,
                    ownership_transfer_count=4, ownership_transfer_time_total=0.002,
                    fetch_storage_page_time=0, twopc_remote_fetch_count=0)
        report = self.report([node], 1)
        details = rows(report, "time_details")
        self.assertNotIn("ownership_transfer", details)
        transfer = rows(report, "lazy_page_access")["ownership_transfer"]
        self.assertEqual(transfer[:5], ["0.400", "200.000", "500.000", "4", "0.002"])
        self.assertNotIn("overlapping_diagnostics", details)
        self.assertNotIn("storage_page_fetch_all", details)
        self.assertNotIn("remote_2pc_fetch", details)
        node.update(fetch_storage_page_time=0.01, twopc_remote_fetch_count=2,
                    twopc_remote_fetch_time=0.004)
        details = rows(self.report([node], 1), "time_details")
        self.assertEqual(details["storage_page_fetch_all"][:3], ["10", "0.010", "1.000"])
        self.assertEqual(details["remote_2pc_fetch"][:3], ["2", "0.004", "2.000"])

    def test_page_routes_and_actual_wait_denominator(self):
        node = dict(Test_try_commit="10 9", ownership_transfer_count=8)
        routes = dict(local_ready=10, local_manager=1, owner_manager=2, forwarded_page=3,
                      local_upgrade=2, storage_page=0)
        for phase in ("begin", "execute", "commit", "abort", "unscoped"):
            for path, calls in routes.items():
                prefix = f"stats_lazy_page_{phase}_{path}_"
                count = calls if phase == "execute" else 0
                waits = int(phase == "execute" and path == "forwarded_page")
                for key, value in dict(count=count, ns=count * 100000, local_lock_ns=count * 1000,
                                       transfer_log_wait_count=waits, transfer_log_wait_ns=waits * 60000).items():
                    node[prefix + key] = value
        access = rows(self.report([node], 1), "lazy_page_access")
        self.assertNotIn("remote_page_receive", access)
        self.assertEqual(access["├─ forwarded_page"][:4], ["0.300", "30.000", "100.000", "3"])
        self.assertEqual(access["│  └─ page_transfer_log_wait"][:4], ["0.100", "6.000", "60.000", "1"])
        node["stats_lazy_page_execute_wait_release_count"] = 1
        self.assertIn("└─ wait_release", rows(self.report([node], 1), "lazy_page_access"))

    def test_check_details_are_validated_but_hidden(self):
        stages = ("locate_record", "acquire_page", "check_record", "update_record", "undo",
                  "release_page", "remote_access", "local_record_access", "parallel_fetch_wait", "other")
        node = {"stats_execute_" + k + "_ns": 0 for k in stages}
        node.update(stats_commit_read_only_count=0, stats_txn_completed=2,
                    stats_txn_execute_ns=60000, stats_execute_check_record_ns=60000)
        self.assertNotIn("│  │  ├─ read_visibility", self.report([node], 1))
        names = ("read_visibility", "old_writer", "write_lock", "write_conflict_check", "row_copy", "other")
        node.update({"stats_check_" + k + "_ns": 10000 for k in names})
        detail = rows(self.report([node], 1), "time_details")
        labels = list(detail)
        self.assertEqual(labels[labels.index("│  ├─ check_record") + 1], "│  ├─ update_record")
        self.assertEqual(detail["│  ├─ check_record"][2], "0.030")
        node["stats_check_row_copy_ns"] = 0
        self.assertIn("do not sum to the parent", self.report([node], 1))

    def test_create_breakdown(self):
        self.assertEqual(create_breakdown([{}]), "")
        node = dict(undo_create_count=2, undo_append_first_count=2, undo_append_rollover_count=0,
                    undo_append_first_fetch_ns=16000)
        node.update({"undo_create_" + part + "_ns": 2000 for part in CREATE_PARTS})
        summary, _ = mvcc_timing_report([node, node], {}, 4)
        self.assertNotIn("undo_create_details", summary)
        detail = rows(create_breakdown([node, node]), "undo_create_details")
        self.assertEqual(detail["wrapper"][:2], ["4", "1.000"])
        self.assertEqual(detail["first_fetch"][:2], ["4", "8.000"])
        self.assertIn("incomplete", create_breakdown([node, {}]))
        node["undo_append_rollover_count"] = 1
        self.assertIn("do not reconcile", create_breakdown([node]))
        node["undo_append_first_count"] = 1
        self.assertNotIn("wrapper", create_breakdown([node]))

    def test_append_partition_and_legacy_lazy(self):
        node = {"undo_append_count": 4, "undo_append_ns": 32000}
        def render(nodes):
            return mvcc_timing_report(nodes, {}, 2, execution_details=True, lazy=True)[0]
        legacy = render([node])
        self.assertIn("undo_append", rows(legacy, "mvcc_undo_write"))
        self.assertNotIn("undo_append_details", legacy)
        for path in APPEND_PATHS:
            prefix = "undo_append_" + path + "_"
            node[prefix + "count"] = 1
            for part in APPEND_PARTS:
                node[prefix + part + "_ns"] = 1000
        report = render([node, node])
        self.assertNotIn("undo_append_details", report)
        detail = rows(report, "mvcc_undo_write")
        start = list(detail).index("undo_append")
        self.assertEqual(list(detail)[start:start + 5],
                         ["undo_append", "├─ first", "├─ existing", "├─ rollover", "└─ rejected"])
        self.assertEqual(detail["undo_append"][:4], ["32.000", "4.000", "8.000", "8"])
        self.assertEqual(detail["├─ rollover"][:4], ["8.000", "1.000", "8.000", "2"])
        self.assertIn("fetch=1.000", detail["├─ rollover"][-1])
        self.assertIn("incomplete counters", render([node, {}]))
        node["undo_append_ns"] += 1
        self.assertIn("do not reconcile", render([node]))

    def test_cluster_values_and_zero_calls(self):
        report = self.report([
            {"tso_snapshot_rpc_count": 1, "tso_snapshot_rpc_ns": 1000, "tso_commit_rpc_count": 0,
             "tso_commit_rpc_ns": 0, "undo_pages": 4, "undo_evictions": 0, "mvcc_history_steps": 11},
            {"tso_snapshot_rpc_count": 3, "tso_snapshot_rpc_ns": 15000, "tso_commit_rpc_count": 0,
             "tso_commit_rpc_ns": 0, "undo_pages": 6, "undo_evictions": 0},
        ], expected=2)
        timings = rows(report, "mvcc_begin")
        self.assertEqual(timings["tso_snapshot_rpc"][2:5], ["4.000", "4", "0.016"])
        self.assertNotIn("tso_commit_rpc", rows(report, "mvcc_commit"))
        self.assertEqual(sum(line.split("|")[1].strip() == "operation" for line in report.splitlines()
                             if line.startswith("title") and "|" in line and "calls_per_attempt" in line), 1)
        self.assertIn("Zero calls: tso_commit_rpc.", report)
        activity = rows(report, "undo_activity")
        self.assertEqual(set(activity), {"undo_pages", "undo_evictions", "undo_permission_transfers",
                         "undo_remote_fetches", "undo_capacity_rejects", "undo_admitted_reservations",
                         "mvcc_history_steps"})
        self.assertEqual(activity["undo_pages"][:4], ["end gauge", "10", "4", "6"])
        self.assertEqual(activity["undo_evictions"][:4], ["counter", "0", "0", "0"])
        self.assertEqual(activity["mvcc_history_steps"][:4], ["counter", "N/A", "11", "N/A"])

    def test_incomplete_and_non_mvcc_trials_keep_missing_values(self):
        incomplete = self.report([{"undo_pages": 7}], expected=2)
        self.assertEqual(rows(incomplete, "undo_activity")["undo_pages"][:3], ["end gauge", "N/A", "7"])
        legacy = self.report([{}], expected=1, mode="eager")
        self.assertEqual(rows(legacy, "mvcc_begin")["tso_snapshot_rpc"][:3], ["N/A"] * 3)
        self.assertEqual(rows(legacy, "undo_activity")["undo_evictions"][:3], ["counter", "N/A", "N/A"])


class CommitPhaseReportTest(unittest.TestCase):
    def test_modern_legacy_and_missing_phase_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            node = case / "node0"
            node.mkdir()
            result = node / "result.txt"
            raw = ("Test_try_commit=10 9\ntx_write_prepare_log_time=0.003\n"
                   "tx_write_backup_log_time=0\ntx_write_commit_log_time2=0\n"
                   "single_txn_count=0\ndistribute_txn_count=0\n")
            result.write_text(raw)
            metadata = {"node_count": 1, "system_name": "2pc"}
            self.assertAlmostEqual(write_stats(case, metadata)["prepare_ms_per_attempt"], 0.3)
            result.write_text(raw + "stats_commit_multi_writer_prepare_ns=8000000\n"
                              "stats_commit_multi_writer_decision_log_ns=0\n"
                              "stats_commit_multi_writer_count=2\nstats_commit_read_only_count=4\n"
                              "stats_commit_single_local_count=3\nstats_commit_single_remote_count=1\n")
            overview = write_stats(case, metadata)
            self.assertAlmostEqual(overview["prepare_ms_per_attempt"], 0.8)
            self.assertEqual(overview["backup_ms_per_attempt"], 0)
            self.assertIsNone(overview["distributed_commit_ms_per_attempt"])
            paths = rows((case / "stats.log").read_text(), "commit_path_stats")
            self.assertEqual(paths["multi_writer_2pc"][0], "2")
            self.assertEqual(paths["single_writer_fast_path"][0], "8")
            self.assertIsNone(write_stats(case, dict(metadata, node_count=2))["prepare_ms_per_attempt"])


class CornusTimingReportTest(unittest.TestCase):
    def test_signed_lead_and_post_flush_breakdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            case = Path(tmp)
            (case / "node0").mkdir()
            (case / "node0/result.txt").write_text(
                "cornus_notify_ahead_count=2\ncornus_notify_ahead_ns=3000\n"
                "cornus_notify_behind_count=1\ncornus_notify_behind_ns=6000\n")
            (case / "storage").mkdir()
            source = case / "storage/storage_timing_stats.txt"
            phases = dict(batch=16000, decode=3000, parse=1000, encode=4000,
                          vote_lock_wait=2000, vote_lock_hold=2500, dispatch=1500)
            source.write_text("".join(f"storage_prepare_{p}_count=2\nstorage_prepare_{p}_ns={n}\n"
                                      for p, n in phases.items()))
            write_stats(case, {"node_count": 1})
            text = (case / "stats.log").read_text()
            self.assertEqual(rows(text, "storage_prepare_timing")["scan_other"][2], "1.000")
            self.assertIn(["2", "1", "-1.000"], [v[:3] for v in rows(text, "cornus_notify_timing").values()])
            source.unlink()
            write_stats(case, {"node_count": 2})
            self.assertEqual(rows((case / "stats.log").read_text(), "storage_prepare_timing")["encode"][0], "N/A")


class StorageDeviceReportTest(unittest.TestCase):
    def report(self, byte_samples, section="storage_device_bytes"):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            for idx, bounds in enumerate(((0, 4), (1, 3))):
                node = case / f"node{idx}"
                node.mkdir()
                (node / "result.txt").touch()
                (node / "compute.out").write_text("".join(
                    f"[2026-11-24 12:00:0{second}.000] [Node {idx}] [Commit TPS] 1\n" for second in bounds))
            storage = case / "storage"
            storage.mkdir()
            with (storage / "disk_io.jsonl").open("w") as output:
                for second, counters in enumerate(byte_samples):
                    sample = dict(device="disk0", time=f"2026-11-24 12:00:0{second}",
                                  monotonic_s=100 + second, reads=10 * second, writes=4 * second, **counters)
                    output.write(json.dumps(sample) + "\n")
            write_stats(case, {"node_count": 2})
            section_rows = rows((case / "stats.log").read_text(), section)
            return next(iter(section_rows.values()))

    def test_cpu_uses_tps_window_and_process_ticks(self):
        samples = [dict(host_ticks=i * 800, busy_ticks=i * 400, steal_ticks=i * 8, logical_cpus=8,
                        storage_pid=123, storage_start="100", storage_cpu_s=t)
                   for i, t in enumerate([0, 4, 6, 9, 15])]
        self.assertEqual(self.report(samples, "storage_cpu"), ["8", "50.000", "1.000", "2.500", "3.000"])
        samples[2]["storage_start"] = "200"
        self.assertEqual(self.report(samples, "storage_cpu")[-2:], ["N/A", "N/A"])

    def test_bandwidth_uses_common_tps_window(self):
        # Samples at 00 and 04 lie outside the 01..03 overlap of the two nodes.
        mib = 2**20
        samples = [dict(read_bytes=r * mib, write_bytes=w * mib)
                   for r, w in ((1, 1), (50, 75), (52, 75), (53, 76), (90, 80))]
        values = self.report(samples)
        self.assertEqual(values[:5], ["2", str(3 * mib), str(mib), "1.500", "0.500"])
        self.assertIn("drain", values[5])

    def test_legacy_counters_and_measured_zero(self):
        self.assertEqual(self.report([{}] * 5)[:5], ["2", "N/A", "N/A", "N/A", "N/A"])
        self.assertEqual(self.report([{"read_bytes": 17}] * 5)[:5], ["2", "0", "N/A", "0.000", "N/A"])
