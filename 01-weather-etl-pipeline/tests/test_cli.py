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


if __name__ == "__main__":
    unittest.main()
