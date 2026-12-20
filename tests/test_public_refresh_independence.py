"""Exercise independent public refresh outcomes through the CLI entry point."""
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from public_data import run_refresh


class IndependentRefreshTest(unittest.TestCase):
    def test_both_lanes_are_attempted_and_failure_is_preserved(self):
        for first_fails, second_fails in ((True, False), (False, True), (False, False)):
            with self.subTest(first_fails=first_fails, second_fails=second_fails):
                with tempfile.TemporaryDirectory() as temp:
                    root = Path(temp)
                    shutil.copyfile(run_refresh.__file__, root / "run_refresh.py")
                    for name, fails in (("refresh", first_fails), ("publish_history", second_fails)):
                        (root / (name + ".py")).write_text(
                            f"print('{name}', flush=True)\nraise SystemExit({int(fails)})\n"
                        )
                    for arguments, prior_failure in ((["fetch"], False),
                            (["publish", "success"], False), (["publish", "failure"], True)):
                        result = subprocess.run(
                            [sys.executable, str(root / "run_refresh.py"), *arguments],
                            check=False, capture_output=True, text=True,
                        )
                        self.assertEqual(result.stdout.splitlines(), ["refresh", "publish_history"])
                        self.assertEqual(result.returncode, int(first_fails or second_fails or prior_failure))
