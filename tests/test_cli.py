import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from mptcp_owner_validator.cli import main


class CliTests(unittest.TestCase):
    def test_version(self) -> None:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as exited:
                main(["--version"])
        self.assertEqual(exited.exception.code, 0)
        self.assertIn("1.0.0", output.getvalue())

    def test_run_small_simulation(self) -> None:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(["run", "--seed", "3", "--packet-count", "64", "--mode", "safe"])
        self.assertEqual(code, 0)
        self.assertIn("recovery=200.0ms", output.getvalue())

    def test_acceptance_command_writes_passing_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "acceptance.json"
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                code = main(
                    [
                        "acceptance",
                        "--seeds",
                        "7",
                        "--packet-count",
                        "12000",
                        "--output",
                        str(output_path),
                        "--strict",
                    ]
                )
            self.assertEqual(code, 0, output.getvalue())
            report = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertTrue(report["overallPassed"])
            self.assertEqual(report["gateSummary"]["failed"], 0)
            self.assertTrue(report["deterministicReplay"]["pass"])


if __name__ == "__main__":
    unittest.main()
