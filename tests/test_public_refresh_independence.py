"""Exercise per-input public refresh outcomes through the CLI entry point."""
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from public_data import run_refresh


class IndependentRefreshTest(unittest.TestCase):
    def test_failed_fetch_cannot_publish_even_if_it_left_a_staged_file(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            shutil.copyfile(run_refresh.__file__, root / "run_refresh.py")
            for name in ("refresh", "publish_history"):
                (root / (name + ".staged")).touch()
                (root / (name + ".py")).write_text(
                    "from pathlib import Path\n"
                    f"assert Path(__file__).with_name('{name}.staged').is_file()\n"
                    f"print('{name}')\n"
                    "raise SystemExit(int(Path(__file__).with_suffix('.fail').exists()))\n"
                )

            cases = (
                ("failure", "success", ["publish_history"], 1),
                ("success", "failure", ["refresh"], 1),
                ("failure", "failure", [], 1),
                ("success", "success", ["refresh", "publish_history"], 0),
                ("skipped", "success", [], 1),
            )
            for snapshot, history, published, code in cases:
                with self.subTest(snapshot=snapshot, history=history):
                    result = subprocess.run(
                        [sys.executable, str(root / "run_refresh.py"), "publish", snapshot, history],
                        check=False, capture_output=True, text=True,
                    )
                    self.assertEqual(result.stdout.splitlines(), published)
                    self.assertEqual(result.returncode, code)

            (root / "refresh.fail").touch()
            result = subprocess.run(
                [sys.executable, str(root / "run_refresh.py"), "publish", "success", "success"],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(result.stdout.splitlines(), ["refresh", "publish_history"])
            self.assertEqual(result.returncode, 1)

    def test_child_launch_error_is_classified_without_suppressing_other_input(self):
        from types import SimpleNamespace
        from unittest.mock import patch

        with patch.object(run_refresh.subprocess, "run",
                          side_effect=[OSError("unavailable binary"), SimpleNamespace(returncode=0)]) as child:
            self.assertTrue(run_refresh.run("publish", "success", "success"))
            scripts = [Path(call.args[0][2]).name for call in child.call_args_list]
            self.assertEqual(scripts, ["refresh.py", "publish_history.py"])
