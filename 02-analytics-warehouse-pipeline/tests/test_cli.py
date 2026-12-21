"""End-to-end CLI tests for warehouse_pipeline."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from warehouse_pipeline.cli import main

SAMPLE_FEED_DIR = Path(__file__).resolve().parent.parent / "examples" / "raw_feed"


class TestCLI(unittest.TestCase):
    def test_cli_init_run_query_quality_and_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite:///{Path(tmpdir) / 'cli_warehouse.db'}"

            init_out = io.StringIO()
            with contextlib.redirect_stdout(init_out):
                code = main(["--database-url", db_url, "init-db"])
            self.assertEqual(code, 0)

            run_out = io.StringIO()
            with contextlib.redirect_stdout(run_out):
                code = main(["--database-url", db_url, "run", "--input-dir", str(SAMPLE_FEED_DIR)])
            self.assertEqual(code, 0)
            run_payload = json.loads(run_out.getvalue())
            self.assertEqual(run_payload["status"], "succeeded")
            self.assertTrue(run_payload["quality"]["all_passed"])

            query_out = io.StringIO()
            with contextlib.redirect_stdout(query_out):
                code = main(["--database-url", db_url, "query", "--mart", "daily_revenue"])
            self.assertEqual(code, 0)
            daily_rows = json.loads(query_out.getvalue())
            self.assertEqual(len(daily_rows), 4)

            qc_out = io.StringIO()
            with contextlib.redirect_stdout(qc_out):
                code = main(["--database-url", db_url, "quality-check"])
            self.assertEqual(code, 0)
            qc_payload = json.loads(qc_out.getvalue())
            self.assertTrue(qc_payload["all_passed"])

            status_out = io.StringIO()
            with contextlib.redirect_stdout(status_out):
                code = main(["--database-url", db_url, "status"])
            self.assertEqual(code, 0)
            status_payload = json.loads(status_out.getvalue())
            self.assertEqual(len(status_payload["runs"]), 1)
            self.assertEqual(status_payload["runs"][0]["status"], "succeeded")
            self.assertEqual(len(status_payload["watermarks"]), 4)

            history_out = io.StringIO()
            with contextlib.redirect_stdout(history_out):
                code = main(["--database-url", db_url, "query", "--mart", "customer_history"])
            self.assertEqual(code, 0)
            history_rows = json.loads(history_out.getvalue())
            self.assertEqual(len(history_rows), 6)


if __name__ == "__main__":
    unittest.main()
