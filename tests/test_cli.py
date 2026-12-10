import io
import json
import contextlib
import tempfile
import unittest
from pathlib import Path

from cgroup_reclaim_handoff.cli import main


class CLITests(unittest.TestCase):
    def test_demo_command_prints_passing_summary(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            return_code = main(["demo"])
        self.assertEqual(return_code, 0)
        summary = json.loads(output.getvalue())
        self.assertTrue(summary["passed"])
        self.assertLessEqual(summary["recovery_time_seconds"], 10.0)

    def test_report_command_writes_strict_json(self):
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "report.json"
            return_code = main(
                ["report", "--quick", "--output", str(output_path), "--strict"]
            )
            self.assertEqual(return_code, 0)
            report = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertTrue(output_path.exists())


if __name__ == "__main__":
    unittest.main()
