# Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import performance_test as benchmark


def _write(root, engine, query, name, text):
    path = Path(root) / engine / query / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


class ValidateTests(unittest.TestCase):
    def _validate(self, root, queries):
        with redirect_stdout(StringIO()):
            return benchmark.validate(
                str(Path(root) / "sirius"), str(Path(root) / "duckdb"), queries
            )

    def test_matching_results_pass(self):
        with tempfile.TemporaryDirectory() as root:
            for engine in ("duckdb", "sirius"):
                _write(root, engine, "q1", "result.txt", "(1,)\n")
            self.assertEqual(self._validate(root, [1])[1]["status"], "success")

    def test_a_failed_iteration_is_an_error_despite_an_earlier_result(self):
        with tempfile.TemporaryDirectory() as root:
            for engine in ("duckdb", "sirius"):
                _write(root, engine, "q1", "result.txt", "(1,)\n")
                _write(root, engine, "q2", "result.txt", "(2,)\n")
            _write(
                root, "sirius", "q1", "error.txt", "iter1 query: RuntimeError: boom\n"
            )
            _write(
                root, "duckdb", "q2", "error.txt", "iter0 query: RuntimeError: boom\n"
            )
            results = self._validate(root, [1, 2])
            self.assertEqual(results[1]["status"], "error")
            self.assertIn("sirius", results[1]["detail"])
            self.assertEqual(results[2]["status"], "error")
            self.assertIn("duckdb", results[2]["detail"])

    def test_tpch_order_by_allows_tie_group_permutations_and_rejects_out_of_order(self):
        q11_sql = {"q11": "select ps_partkey, value from t order by value desc"}
        with tempfile.TemporaryDirectory() as root:
            _write(
                root,
                "duckdb",
                "q11",
                "result.txt",
                "(10, Decimal('200.00'))\n"
                "(5350537, Decimal('100.00'))\n"
                "(682601, Decimal('100.00'))\n"
                "(99, Decimal('50.00'))\n",
            )
            _write(
                root,
                "sirius",
                "q11",
                "result.txt",
                "(10, Decimal('200.00'))\n"
                "(682601, Decimal('100.00'))\n"
                "(5350537, Decimal('100.00'))\n"
                "(99, Decimal('50.00'))\n",
            )
            with redirect_stdout(StringIO()):
                results = benchmark.validate(
                    str(Path(root) / "sirius"),
                    str(Path(root) / "duckdb"),
                    [11],
                    query_texts=q11_sql,
                )
            self.assertEqual(results[11]["status"], "success")

            _write(
                root,
                "sirius",
                "q11",
                "result.txt",
                "(99, Decimal('50.00'))\n"
                "(10, Decimal('200.00'))\n"
                "(682601, Decimal('100.00'))\n"
                "(5350537, Decimal('100.00'))\n",
            )
            with redirect_stdout(StringIO()):
                results = benchmark.validate(
                    str(Path(root) / "sirius"),
                    str(Path(root) / "duckdb"),
                    [11],
                    query_texts=q11_sql,
                )
            self.assertEqual(results[11]["status"], "validation")

    def test_validate_checks_every_iteration_and_catches_iter0_corruption(self):
        with tempfile.TemporaryDirectory() as root:
            _write(root, "duckdb", "q1", "result.txt", "(10, Decimal('200.00'))\n")
            _write(
                root, "sirius", "q1/iter_0", "result.txt", "(10, Decimal('999.00'))\n"
            )
            _write(
                root, "sirius", "q1/iter_1", "result.txt", "(10, Decimal('200.00'))\n"
            )
            _write(root, "sirius", "q1", "result.txt", "(10, Decimal('200.00'))\n")
            statuses = {}
            with redirect_stdout(StringIO()):
                results = benchmark.validate(
                    str(Path(root) / "sirius"),
                    str(Path(root) / "duckdb"),
                    [1],
                    iterations=2,
                    iteration_results=statuses,
                )
            self.assertEqual(statuses, {(1, 0): "validation", (1, 1): "success"})
            self.assertEqual(results[1]["status"], "validation")
            self.assertIn("iter_0", results[1]["detail"])

    def test_has_top_level_order_by_ignores_comments_and_escaped_quotes(self):
        self.assertTrue(
            benchmark._has_top_level_order_by(
                "-- don't confuse quotes\n/* order by in block comment */ SELECT 'it''s fine' FROM t ORDER BY 1"
            )
        )
        self.assertFalse(
            benchmark._has_top_level_order_by(
                "-- order by 1\nSELECT /* order by 2 */ 'order by 3', \"order by\" FROM (SELECT 1 ORDER BY 1)"
            )
        )

    def test_tpch_order_check_active_even_when_query_texts_omitted(self):
        with tempfile.TemporaryDirectory() as root:
            _write(
                root,
                "duckdb",
                "q11",
                "result.txt",
                "(10, Decimal('200.00'))\n(99, Decimal('50.00'))\n",
            )
            _write(
                root,
                "sirius",
                "q11",
                "result.txt",
                "(99, Decimal('50.00'))\n(10, Decimal('200.00'))\n",
            )
            results = self._validate(root, [11])
            self.assertEqual(results[11]["status"], "validation")

    def test_identical_unsorted_tpch_rows_fail_and_other_workloads_keep_ties(self):
        with tempfile.TemporaryDirectory() as root:
            for engine in ("sirius", "duckdb"):
                _write(root, engine, "q11", "result.txt", "(1, 2)\n(1, 3)\n")
            self.assertEqual(self._validate(root, [11])[11]["status"], "validation")
            _write(root, "sirius", "q11", "result.txt", "(1, 3)\n(1, 2)\n")
            result = benchmark.validate(
                Path(root) / "sirius",
                Path(root) / "duckdb",
                [11],
                workload=object(),
                query_texts={"q11": "SELECT * FROM t ORDER BY 1"},
            )
            self.assertEqual(result[11]["status"], "success")

    def test_limit_boundary_uses_complete_cpu_group_and_preserves_counts(self):
        with tempfile.TemporaryDirectory() as root, benchmark.duckdb.connect() as cpu:
            sql = (
                "SELECT * FROM (VALUES (1, 30), (2, 20), (3, 20), (4, 20), (5, 10)) t(k, v) "
                "ORDER BY v DESC LIMIT 3"
            )
            _write(root, "duckdb", "q11", "result.txt", "(1, 30)\n(2, 20)\n(3, 20)\n")
            for tail, status in (
                ("(4, 20)\n(2, 20)", "success"),
                ("(4, 20)\n(4, 20)", "validation"),
                ("(4, 20)\n(9, 20)", "validation"),
                ("(4, 20)\n(5, 10)", "validation"),
            ):
                with self.subTest(tail=tail):
                    _write(root, "sirius", "q11", "result.txt", f"(1, 30)\n{tail}\n")
                    results = benchmark.validate(
                        Path(root) / "sirius",
                        Path(root) / "duckdb",
                        [11],
                        query_texts={"q11": sql},
                        fetch_boundary=lambda query, params: cpu.execute(
                            query, params
                        ).fetchall(),
                    )
                    self.assertEqual(results[11]["status"], status)

    def test_require_exact_iteration_indices_when_requested(self):
        with tempfile.TemporaryDirectory() as root:
            for engine in ("sirius", "duckdb"):
                _write(root, engine, "q6", "result.txt", "(1,)\n")
            for indices in ((), (1, 2)):
                for i in indices:
                    _write(root, "sirius", f"q6/iter_{i}", "result.txt", "(1,)\n")
                result = benchmark.validate(
                    Path(root) / "sirius", Path(root) / "duckdb", [6], iterations=2
                )
                self.assertEqual(result[6]["status"], "error")

    def test_audit_sirius_logs_strict_gates(self):
        with tempfile.TemporaryDirectory() as root:
            log_dir = Path(root) / "logs"
            log_dir.mkdir()
            bench_dir = Path(root) / "bench"
            bench_dir.mkdir()

            # Missing log file must fail, never pass silently.
            with self.assertRaises(SystemExit):
                benchmark.audit_sirius_logs(
                    str(log_dir), str(bench_dir), expected_runs=1
                )

            # Complete correlated log passes.
            log_text = (
                "QueryBegin: instance=inst1 connection=1 query=1 SQL: SELECT 1\n"
                "Transparent GPU execution: query completed (instance=inst1 connection=1 query=1)\n"
                "[io_attribution] query_delta role=scan_kvikio instance=inst1 connection=1 query=1 "
                "scan_backend_bytes=100 demand_host_bytes=100 prefetch_bytes=0 "
                "demand_device_bytes=0 dual_target_bytes=0 cache_hit_bytes=0 error_count=0 canceled_count=0 disk_spill_read_bytes=0 "
                "disk_spill_write_bytes=0 disk_spill_error_count=0 disk_spill_canceled_count=0\n"
                "[io_attribution] session_total role=scan_kvikio scan_backend_bytes=100 "
                "demand_host_bytes=100 prefetch_bytes=0 demand_device_bytes=0 dual_target_bytes=0 "
                "cache_hit_bytes=0 error_count=0 canceled_count=0 disk_spill_read_bytes=0 "
                "disk_spill_write_bytes=0 disk_spill_error_count=0 disk_spill_canceled_count=0\n"
            )
            begin, complete, delta, session = log_text.splitlines(keepends=True)
            run = begin + delta + complete
            other = run.replace("query=1", "query=2")
            control = other.replace("SELECT 1", "SELECT 99")
            day1 = log_dir / "sirius_20260101.log"
            day2 = log_dir / "sirius_20260102.log"

            def audit(queries, iterations=1):
                return benchmark.audit_sirius_logs(
                    log_dir,
                    bench_dir,
                    expected_runs=len(queries) * iterations,
                    expected_provider="kvikio",
                    queries=queries,
                    query_texts={"q1": "SELECT 1", "q6": "SELECT 6"},
                    require_backend_bytes=True,
                )

            day1.write_text(control + begin)
            day2.write_text(delta + complete + session.replace("=100", "=200"))
            summary = audit([1])
            self.assertEqual(summary["sum_query_delta_backend_bytes"], 100)
            self.assertEqual(summary["matched_benchmark_gpu_completions"], 1)
            self.assertEqual(summary["matched_benchmark_query_deltas"], 1)
            day2.unlink()
            for order in ((1, 6, 1, 6), (1, 1, 6, 6)):
                events = "".join(
                    run.replace("query=1", f"query={i}").replace(
                        "SELECT 1", f"SELECT {q}"
                    )
                    for i, q in enumerate(order, 1)
                )
                day1.write_text(events + session.replace("=100", "=400"))
                runs = audit([1, 6], iterations=2)["benchmark_runs"]
                self.assertEqual(
                    {(r["query"], r["iteration"]) for r in runs},
                    {("q1", 0), ("q1", 1), ("q6", 0), ("q6", 1)},
                )

            for events, expected in (
                (run + other, [1, 6]),
                (run.replace(" disk_spill_canceled_count=0", ""), [1]),
                (run.replace("cache_hit_bytes=0", "cache_hit_bytes=-1"), [1]),
                (run.replace("query_delta", "query_overlap"), [1]),
                (run + "backend uring did not build its prefetching cache\n", [1]),
                (run.replace("error_count=0", "error_count=1 error_count=0", 1), [1]),
                (begin + run, [1]),
                (run + complete, [1]),
                (run + delta, [1]),
                (begin + control + complete + delta, [1]),
                (control + begin + delta, [1]),
                (control + run.replace("=100", "=0"), [1]),
                (run.replace("scan_kvikio", "scan_native"), [1]),
                (run.replace("=100", "=400"), [1]),
                (run + "Transparent execution: CPU fallback query completed\n", [1]),
                (run + "[2026-12-17 13:14:15.123] [error] [foo:1] failed\n", [1]),
            ):
                with self.subTest(events=events), self.assertRaises(SystemExit):
                    day1.write_text(events + session.replace("=100", "=300"))
                    audit(expected)
            day1.write_text(
                begin
                + "falling back to DuckDB CPU\n"
                + "Transparent execution: CPU fallback query completed\n"
                + session
            )
            with self.assertRaisesRegex(SystemExit, "detected 1 silent CPU fallback"):
                audit([1])
            for field in (
                "error_count",
                "canceled_count",
                "disk_spill_error_count",
                "disk_spill_canceled_count",
            ):
                with self.subTest(field=field), self.assertRaises(SystemExit):
                    day1.write_text(log_text.replace(f"{field}=0", f"{field}=1", 1))
                    audit([1])

            # cuFile backend must not expect a scan_native/scan_kvikio role.
            cufile_cfg = bench_dir / "resolved_config.yaml"
            cufile_cfg.write_text(
                "sirius:\n  executor:\n    scan_manager:\n      backend: cufile\n"
            )
            self.assertIsNone(
                benchmark._resolve_effective_provider(None, str(bench_dir), None)
            )

    def test_resolve_duckdb_results_dir_checks_all_queries_and_metadata(self):
        with tempfile.TemporaryDirectory() as root:
            _write(root, "duckdb", "q1", "result.txt", "(1,)\n")
            (Path(root) / "metadata.json").write_text('{"scale_factor": 10}\n')
            with self.assertRaises(SystemExit):
                benchmark._resolve_duckdb_results_dir(root, queries=[1, 2])
            with self.assertRaises(SystemExit):
                benchmark._resolve_duckdb_results_dir(
                    root, queries=[1], scale_factor=30
                )
            self.assertEqual(
                benchmark._resolve_duckdb_results_dir(
                    root, queries=[1], scale_factor=10
                ),
                str(Path(root) / "duckdb"),
            )

    def test_legacy_run_requires_matching_sql_and_uses_separate_logs(self):
        sql = benchmark.queries_for_scale_factor(30)
        with tempfile.TemporaryDirectory() as root, patch.object(
            benchmark, "datetime"
        ) as clock:
            clock.now.return_value.strftime.return_value = "20261218_000000"
            clock.now.return_value.isoformat.return_value = "2026-12-18"
            args = (root, "isolated", 1, "cpu", [11], "", "none", 30, sql)
            run, _, logs = benchmark.setup_benchmark_dir(*args)
            self.assertNotEqual(logs, benchmark.setup_benchmark_dir(*args)[2])
            _write(run, "duckdb", "q11", "result.txt", "(1, 2)\n")
            self.assertEqual(
                benchmark._resolve_duckdb_results_dir(run, [11], 30, sql, strict=True),
                str(Path(run) / "duckdb"),
            )
            (Path(run) / "queries" / "q11.sql").write_text("SELECT 0.00001")
            with self.assertRaises(SystemExit):
                benchmark._resolve_duckdb_results_dir(run, [11], 30, sql, strict=True)

    def test_verify_runtime_completeness(self):
        with tempfile.TemporaryDirectory() as root:
            csv_path = Path(root) / "runtimes.csv"
            csv_path.write_text(
                "engine,query,iteration,runtime_s\n"
                "sirius,q1,0,0.123\n"
                "sirius,q1,1,0.111\n"
                "sirius,TOTAL,0,0.123\n"
            )
            benchmark.verify_runtime_completeness(str(csv_path), ["sirius"], [1], 2)
            with self.assertRaises(SystemExit):
                benchmark.verify_runtime_completeness(
                    str(csv_path), ["sirius"], [1, 2], 2
                )
            original = csv_path.read_text()
            for row in ("sirius,q1,1,0.111", "sirius,q1,2,0.111", "sirius,q1,2,nan"):
                with self.subTest(row=row), self.assertRaises(SystemExit):
                    csv_path.write_text(original + row + "\n")
                    benchmark.verify_runtime_completeness(
                        csv_path, ["sirius"], [1], 3 if "nan" in row else 2
                    )

    def test_provider_reference_provenance_moves_with_duckdb_directory(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "copied_reference"
            _write(root, "copied_reference", "q11", "result.txt", "(1, 2)\n")
            params = dict(
                queries=[11],
                scale_factor=30,
                query_texts={"q11": "SELECT 1, 2"},
                identity={"source": "sf30"},
            )
            self.assertEqual(
                benchmark._resolve_duckdb_results_dir(directory, **params), directory
            )
            with self.assertRaises(SystemExit):
                benchmark._resolve_duckdb_results_dir(directory, strict=True, **params)
            benchmark._write_tpch_reference(directory, **params)
            self.assertEqual(
                benchmark._resolve_duckdb_results_dir(directory, strict=True, **params),
                directory,
            )
            for changed in (
                dict(scale_factor=1),
                dict(query_texts={"q11": "SELECT 0.00001"}),
                dict(identity={"source": "wrong"}),
            ):
                with self.subTest(changed=changed), self.assertRaises(SystemExit):
                    benchmark._resolve_duckdb_results_dir(
                        directory, strict=True, **(params | changed)
                    )
            (directory / "q11/result.txt").write_text("")
            with self.assertRaises(SystemExit):
                benchmark._resolve_duckdb_results_dir(directory, strict=True, **params)


if __name__ == "__main__":
    unittest.main()
