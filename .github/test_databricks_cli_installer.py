"""Exercise the real curl retry policy against loopback HTTPS responses."""

from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import os
from pathlib import Path
import shutil
import ssl
import tarfile
import subprocess
import tempfile
from threading import Thread
import unittest
from zipfile import ZipFile


INSTALLER = Path(__file__).with_name("install_databricks_cli.sh")


@contextmanager
def fixture_server(cert, key, replies, archive):
    requests = []

    class ReleaseHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            status = replies[min(len(requests) - 1, len(replies) - 1)]
            self.send_response(status)
            self.send_header("Content-Length", str(len(archive) if status == 200 else 0))
            self.end_headers()
            if status == 200:
                self.wfile.write(archive)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), ReleaseHandler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"https://127.0.0.1:{server.server_port}/release.zip", requests
        finally:
            server.shutdown()
            worker.join()


def make_certificate(cert, key):
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
        "-keyout", str(key), "-out", str(cert),
    ], check=True, capture_output=True, timeout=15)


class DatabricksCliInstallerTests(unittest.TestCase):
    def test_scanner_retries_only_download_and_requires_both_scans(self):
        scanner = INSTALLER.with_name("scan_secrets.sh").read_text(encoding="utf-8")
        output = BytesIO()
        with tarfile.open(fileobj=output, mode="w:gz") as archive:
            stub = b'#!/bin/bash\necho "$1" >> "$RUNNER_TEMP/calls"\nif [ "$1" = "$FAIL_SCOPE" ]; then exit 42; fi\n'
            info = tarfile.TarInfo("gitleaks")
            info.size, info.mode = len(stub), 0o700
            archive.addfile(info, BytesIO(stub))
        valid = output.getvalue()
        pin = "551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb"
        release = "https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz"
        self.assertIn(release, scanner)
        self.assertIn(pin, scanner)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert, key = root / "cert.pem", root / "key.pem"
            make_certificate(cert, key)
            for replies, body, fail_scope, expected_calls, success in (
                ([503, 200], valid, "", ["git", "dir"], True),
                ([503, 503, 503], valid, "", [], False),
                ([404], valid, "", [], False),
                ([200], valid + b"tampered", "", [], False),
                ([200], valid, "git", ["git"], False),
                ([200], valid, "dir", ["git", "dir"], False),
            ):
                with self.subTest(replies=replies, fail_scope=fail_scope, success=success):
                    calls = root / "calls"
                    calls.unlink(missing_ok=True)
                    with fixture_server(cert, key, replies, body) as (url, requests):
                        script = scanner.replace(release, url).replace(pin, sha256(valid).hexdigest())
                        result = subprocess.run(
                            ["bash"], input=script, cwd=root, text=True, capture_output=True, timeout=15,
                            env={"PATH": os.environ["PATH"], "RUNNER_TEMP": directory,
                                 "CURL_CA_BUNDLE": str(cert), "FAIL_SCOPE": fail_scope},
                        )
                    self.assertEqual(len(requests), len(replies), result.stderr)
                    self.assertEqual(result.returncode == 0, success, result.stderr)
                    self.assertEqual(calls.read_text().splitlines() if calls.exists() else [], expected_calls)
                    self.assertEqual(list(root.glob("credential-scan.*")), [])


    def test_bounded_transient_downloads_and_checksum_fail_closed(self):
        real_curl = shutil.which("curl")
        self.assertIsNotNone(real_curl)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert = root / "cert.pem"
            key = root / "key.pem"
            make_certificate(cert, key)
            mock_bin = root / "bin"
            mock_bin.mkdir()
            wrappers = {
                "curl": '''#!/usr/bin/env python3
import os, sys
url = "https://github.com/databricks/cli/releases/download/v1.30.0/databricks_cli_1.30.0_linux_amd64.zip"
args = sys.argv[1:]
args[args.index(url)] = os.environ["FIXTURE_URL"]
curl = os.environ["REAL_CURL"]
os.execv(curl, [curl, "--cacert", os.environ["FIXTURE_CERT"], *args])
''',
                "sha256sum": '''#!/usr/bin/env python3
from hashlib import sha256
from pathlib import Path
import os, sys
assert sys.argv[1:] == ["--check", "--status"]
digest, path = sys.stdin.read().strip().split("  ", 1)
assert digest == "ce4f36656f5089b264516db962f43c8eac2430a0fa921e0deb10dbd9a46181ce"
sys.exit(sha256(Path(path).read_bytes()).hexdigest() != os.environ["FIXTURE_DIGEST"])
''',
            }
            for command, script in wrappers.items():
                helper = mock_bin / command
                helper.write_text(script)
                helper.chmod(0o700)
            output = BytesIO()
            with ZipFile(output, "w") as archive:
                archive.writestr("databricks", "#!/bin/bash\nprintf 'fixture CLI ready\\n'\n")
            valid = output.getvalue()

            cases = (
                ([504, 502, 200], valid, 3, True),
                ([504], valid, 3, False),
                ([404], valid, 1, False),
                ([200], b"corrupt archive", 1, False),
            )
            for replies, body, expected_requests, success in cases:
                with self.subTest(replies=replies, expected_requests=expected_requests, success=success):
                    with tempfile.TemporaryDirectory(dir=root) as case:
                        case = Path(case)
                        github_path = case / "github-path"
                        with fixture_server(cert, key, replies, body) as (url, requests):
                            result = subprocess.run(
                                ["bash", str(INSTALLER)],
                                env={
                                    "PATH": f"{mock_bin}:{os.environ['PATH']}",
                                    "RUNNER_TEMP": str(case),
                                    "GITHUB_PATH": str(github_path),
                                    "REAL_CURL": real_curl,
                                    "FIXTURE_URL": url,
                                    "FIXTURE_CERT": str(cert),
                                    "FIXTURE_DIGEST": sha256(valid).hexdigest(),
                                },
                                capture_output=True, text=True, timeout=15,
                            )
                        self.assertEqual(len(requests), expected_requests, result.stderr)
                        self.assertEqual(result.returncode == 0, success, result.stderr)
                        self.assertEqual("fixture CLI ready" in result.stdout, success)
                        self.assertEqual(github_path.exists(), success)
                        if success:
                            self.assertTrue((Path(github_path.read_text(encoding="utf-8").strip()) / "databricks").is_file())
                        else:
                            self.assertEqual(list(case.glob("databricks-cli.*")), [])


if __name__ == "__main__":
    unittest.main()
