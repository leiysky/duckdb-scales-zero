import contextlib
import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from distduck import explain_query, run_query
from distduck.cli import main as cli_main
from distduck.runtime import engine


class CliAndApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.snap = self.root / "snapshot"
        db = engine(2, 256, self.root / "scratch")
        try:
            for idx, lo in enumerate((0, 50)):
                folder = self.snap / "items"
                folder.mkdir(parents=True, exist_ok=True)
                db.execute(
                    f"COPY (SELECT i % 3 AS grp, i AS val FROM range({lo}, {lo + 50}) r(i)) "
                    "TO ? (FORMAT parquet)",
                    [str(folder / f"part-{idx}.parquet")],
                )
        finally:
            db.close()

    def tearDown(self):
        self.tmp.cleanup()

    def test_python_api_explain_and_run_query(self):
        sql = "SELECT grp, COUNT(*) AS cnt, SUM(val) AS total FROM items GROUP BY grp ORDER BY grp"
        text_plan = explain_query(self.snap, sql, workers=2, show_sql=True)
        self.assertIn("Distributed Plan", text_plan)
        self.assertIn("partial aggregate exchange", text_plan)
        self.assertIn("sql    :", text_plan)

        mermaid_plan = explain_query(self.snap, sql, workers=2, fmt="mermaid")
        self.assertTrue(mermaid_plan.startswith("flowchart BT"))
        self.assertIn("partial aggregate exchange", mermaid_plan)

        res = run_query(self.snap, sql, workers=2, threads=2, memory_mb=256)
        self.assertEqual(res.winner, "distributed")
        self.assertEqual(res.columns, ["grp", "cnt", "total"])
        self.assertEqual(res.rows, [(0, 34, 1683), (1, 33, 1617), (2, 33, 1650)])

    def test_cli_inline_explain_formats_and_overwrite(self):
        sql = "SELECT grp, COUNT(*) AS cnt FROM items GROUP BY grp ORDER BY grp"

        # --explain needs no run directory.
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cli_main(
                [
                    str(self.snap),
                    "-c",
                    sql,
                    "--workers",
                    "2",
                    "--threads",
                    "2",
                    "--explain",
                ]
            )
        self.assertIn("Distributed Plan", buf.getvalue())

        # --explain-mermaid outputs a Mermaid DAG.
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cli_main(
                [
                    str(self.snap),
                    "-c",
                    sql,
                    "--workers",
                    "2",
                    "--threads",
                    "2",
                    "--explain-mermaid",
                ]
            )
        self.assertIn("flowchart BT", buf.getvalue())

        # --format table + --overwrite
        run_dir = self.root / "cli-run"
        for _ in range(2):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                cli_main(
                    [
                        str(self.snap),
                        str(run_dir),
                        "-c",
                        sql,
                        "--workers",
                        "2",
                        "--threads",
                        "2",
                        "--memory-mb",
                        "256",
                        "--format",
                        "table",
                        "--overwrite",
                    ]
                )
            out = buf.getvalue()
            self.assertIn("| grp | cnt |", out)
            self.assertIn("| 0   | 34  |", out)

        # --format csv
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cli_main(
                [
                    str(self.snap),
                    str(run_dir),
                    "-c",
                    sql,
                    "--workers",
                    "2",
                    "--threads",
                    "2",
                    "--memory-mb",
                    "256",
                    "--format",
                    "csv",
                    "--overwrite",
                ]
            )
        self.assertEqual(
            buf.getvalue().splitlines(), ["grp,cnt", "0,34", "1,33", "2,33"]
        )

        # Default json summary + --print-rows
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cli_main(
                [
                    str(self.snap),
                    str(run_dir),
                    "-c",
                    sql,
                    "--workers",
                    "2",
                    "--threads",
                    "2",
                    "--memory-mb",
                    "256",
                    "--print-rows",
                    "--overwrite",
                ]
            )
        lines = buf.getvalue().splitlines()
        summary = json.loads(lines[0])
        self.assertEqual(summary["winner"], "distributed")
        self.assertEqual(summary["rows"], 3)
        self.assertEqual(json.loads(lines[1]), [0, 34])


if __name__ == "__main__":
    unittest.main()
