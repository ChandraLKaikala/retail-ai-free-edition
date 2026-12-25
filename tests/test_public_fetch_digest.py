"""The credentialed publisher must reject even self-consistent file replacements."""
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from public_data import publish_history, refresh


@pytest.mark.parametrize("history", [False, True])
def test_replacement_after_fetch_cannot_authorize_itself(tmp_path, monkeypatch, history):
    sha = "a"*40
    output = tmp_path / "step.outputs"
    for key, value in {"RUNNER_TEMP":str(tmp_path), "GITHUB_SHA":sha,
                       "GITHUB_REF":"refs/heads/main", "GITHUB_OUTPUT":str(output)}.items():
        monkeypatch.setenv(key,value)
    if history:
        module, binding = publish_history, "FETCH_HISTORY_SHA256"
        source = tmp_path / "public-history.parquet"
        source_manifest = source.with_suffix(".json")
        def build(path):
            path.write_bytes(b"PAR1originalPAR1")
            return {"rows":1,"source_revision":"c"*40}
        monkeypatch.setattr(module.history,"build",build)
    else:
        module, binding = refresh, "FETCH_SNAPSHOT_SHA256"
        source_manifest = tmp_path / "public-window.json"
        monkeypatch.setattr(module.source,"feed",lambda *_:[{"code":"original"}])
    module.main("fetch")
    original = source_manifest.read_bytes()
    expected = hashlib.sha256(original).hexdigest()
    monkeypatch.setenv(binding,expected)
    if history:
        source.write_bytes(b"PAR1replacementPAR1")
        receipt = json.loads(original)
        receipt["digest"] = hashlib.sha256(source.read_bytes()).hexdigest()
    else:
        observed, _, revision, _ = json.loads(original)
        replacement = [{"code":"replacement"}]
        receipt = [observed,replacement,revision,refresh.staged_window_digest(replacement,observed,revision)]
    source_manifest.write_text(json.dumps(receipt))
    with patch.object(module,"publish") as publish:
        with pytest.raises(ValueError,match="fetch digest"):
            module.main("publish")
        assert output.read_text() == f"receipt_sha256={expected}\n"
        source_manifest.write_bytes(original)
        if history:
            source.write_bytes(b"PAR1originalPAR1")
        for bad in ("",expected+"\n",expected.upper(),"0"*64):
            monkeypatch.setenv(binding,bad)
            with pytest.raises(ValueError,match="fetch digest"):
                module.main("publish")
        monkeypatch.delenv(binding)
        with pytest.raises(ValueError,match="fetch digest"):
            module.main("publish")
        publish.assert_not_called()
        monkeypatch.setenv(binding,expected)
        module.main("publish")
        publish.assert_called_once()
