"""Regression checks for user- and data-controlled frontend content."""

from pathlib import Path
import subprocess


def test_frontend_renders_untrusted_values_as_text(tmp_path):
    source = (Path(__file__).resolve().parents[1] / "extensions/app/app.py").read_text()
    javascript = source.split("<script>", 1)[1].split("</script>", 1)[0]
    assert "innerHTML" not in javascript
    assert "textContent = String(text ?? '')" in javascript
    assert "document.createTextNode" in javascript
    path = tmp_path / "app.js"
    path.write_text(javascript)
    subprocess.run(["node", "--check", str(path)], check=True)
