"""End-to-end CLI tests for weather_etl."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from weather_etl.cli import main

SAMPLE_JSON = Path(__file__).resolve().parent.parent / "examples" / "open_meteo_sample.json"


class TestCLI(unittest.TestCase):
    def test_cli_init_run_summary_and_status_workflow(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite:///{Path(tmpdir) / 'cli_weather.db'}"

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = main(["--db-url", db_url, "--log-level", "ERROR", "init-db"])
            self.assertEqual(code, 0)
            self.assertIn("Schema initialized", out.getvalue())

            run_out = io.StringIO()
            with contextlib.redirect_stdout(run_out):
                code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "run",
                        "--input-file",
                        str(SAMPLE_JSON),
                    ]
                )
            self.assertEqual(code, 0)
            self.assertIn("status=succeeded", run_out.getvalue())
            self.assertIn("loaded=8", run_out.getvalue())

            summary_out = io.StringIO()
            with contextlib.redirect_stdout(summary_out):
                code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "summary",
                        "--location-key",
                        "berlin-de",
                    ]
                )
            self.assertEqual(code, 0)
            rows = json.loads(summary_out.getvalue())
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["city"], "Berlin")
            self.assertEqual(rows[0]["observations"], 4)

            status_out = io.StringIO()
            with contextlib.redirect_stdout(status_out):
                code = main(["--db-url", db_url, "--log-level", "ERROR", "status"])
            self.assertEqual(code, 0)
            runs = json.loads(status_out.getvalue())
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["status"], "succeeded")

            export_csv = Path(tmpdir) / "daily_export.csv"
            export_out = io.StringIO()
            with contextlib.redirect_stdout(export_out):
                code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "export",
                        "--output",
                        str(export_csv),
                        "--format",
                        "csv",
                        "--dataset",
                        "daily",
                    ]
                )
            self.assertEqual(code, 0)
            self.assertTrue(export_csv.exists())
            self.assertIn("Exported 2 daily row(s)", export_out.getvalue())

            qc_out = io.StringIO()
            with contextlib.redirect_stdout(qc_out):
                code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "quality-check",
                        "--max-age-hours",
                        "24",
                        "--reference-time",
                        "2026-12-21T18:00:00Z",
                    ]
                )
            self.assertEqual(code, 0)
            report = json.loads(qc_out.getvalue())
            self.assertEqual(report["overall_status"], "passed")
            self.assertEqual(report["observations_inspected"], 8)

    def test_cli_run_backfill_date_filter_and_invalid_range(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite:///{Path(tmpdir) / 'backfill.db'}"

            err_out = io.StringIO()
            with contextlib.redirect_stderr(err_out):
                bad_code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "run",
                        "--input-file",
                        str(SAMPLE_JSON),
                        "--start-date",
                        "2026-12-21",
                    ]
                )
            self.assertEqual(bad_code, 2)

            run_out = io.StringIO()
            with contextlib.redirect_stdout(run_out):
                ok_code = main(
                    [
                        "--db-url",
                        db_url,
                        "--log-level",
                        "ERROR",
                        "run",
                        "--input-file",
                        str(SAMPLE_JSON),
                        "--cities",
                        "tirana-al",
                        "--start-date",
                        "2026-12-21",
                        "--end-date",
                        "2026-12-21",
                    ]
                )
            self.assertEqual(ok_code, 0)
            self.assertIn("loaded=4", run_out.getvalue())


if __name__ == "__main__":
    unittest.main()
