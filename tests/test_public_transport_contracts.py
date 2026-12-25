"""Transport and staging checks use only in-memory or temporary fixtures."""
from datetime import datetime, timedelta, timezone
from email.message import Message
from unittest.mock import MagicMock, Mock

import pytest

from public_data import publish_history, refresh, source


@pytest.fixture
def environment(monkeypatch, tmp_path):
    for key, value in {"DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
                       "GITHUB_SHA": "c" * 40, "GITHUB_REF": "refs/heads/main",
                       "RUNNER_TEMP": str(tmp_path)}.items():
        monkeypatch.setenv(key, value)
    return tmp_path


@pytest.mark.parametrize("headers", [["30"], ["2", "30"], ["-1"]])
def test_complete_json_does_not_excuse_inconsistent_content_length(monkeypatch, headers):
    response = MagicMock()
    response.status = 200
    response.read.return_value = b"{}"
    response.headers = Message()
    for value in headers:
        response.headers["Content-Length"] = value
    opener = MagicMock()
    opener.open.return_value.__enter__.return_value = response
    monkeypatch.setattr(refresh, "build_opener", Mock(return_value=opener))
    with pytest.raises(ValueError):
        refresh.request_json(object(), 100)


@pytest.mark.parametrize("failure", ["late", "error"])
def test_contradictory_or_late_success_does_not_certify_sql(environment, monkeypatch, failure):
    clock = [0]
    reply = {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
             "status": {"state": "SUCCEEDED"}, "result": {"data_array": [["1"]]},
             "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1}}

    def answer(request, *_args, **_kwargs):
        if request.get_method() == "POST":
            return dict(reply, status={"state": "PENDING"})
        if failure == "late":
            clock[0] = refresh.SQL_POLL_BUDGET_SECONDS + 1
        else:
            reply["status"]["error"] = {"message": "unexpected failure"}
        return reply

    monkeypatch.setattr(refresh.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(refresh.time, "sleep", lambda _: None)
    monkeypatch.setattr(refresh, "request_json", answer)
    opener = MagicMock()
    monkeypatch.setattr(refresh, "build_opener", Mock(return_value=opener))
    with pytest.raises(RuntimeError):
        refresh.statement("SELECT 1")
    opener.open.assert_not_called()


def test_upload_stream_does_not_follow_mutations_after_digest_check(environment, monkeypatch):
    path = environment / "data.parquet"
    payload = b"PAR1trustedPAR1"
    path.write_bytes(payload)
    digest = publish_history.file_digest(path)
    sent = []

    def upload(request, **_kwargs):
        path.write_bytes(b"PAR1changedPAR1")
        sent.append(request.data.read())
        return MagicMock()

    monkeypatch.setattr(publish_history, "build_opener", Mock(return_value=Mock(open=upload)))
    publish_history.files_request("PUT", "/Volumes/fixture", path, expected_digest=digest)
    assert sent == [payload]


def test_history_fetch_does_not_write_through_dangling_symlink(environment, monkeypatch):
    path = environment / "public-history.parquet"
    path.symlink_to(environment / "unintended.parquet")
    build = Mock(side_effect=lambda target: target.write_bytes(b"PAR1fixturePAR1"))
    monkeypatch.setattr(publish_history.history, "build", build)
    with pytest.raises(ValueError, match="scratch"):
        publish_history.main("fetch")
    build.assert_not_called()


def test_history_digest_does_not_accept_an_alias(environment):
    original = environment / "original.parquet"
    original.write_bytes(b"PAR1fixturePAR1")
    alias = environment / "link.parquet"
    alias.symlink_to(original)
    with pytest.raises(ValueError):
        publish_history.file_digest(alias)


def test_open_prices_error_cannot_be_masked_by_rows():
    today = datetime.now(timezone.utc).date()
    record = {"id": 1, "type": "PRODUCT", "product_code": "123", "price": 1,
              "date": today.isoformat(), "currency": "USD"}
    with pytest.raises(ValueError):
        source.feed(lambda _: {"error": "partial", "items": [record]}, today)


def test_replay_origin_cannot_predate_the_price_observation(monkeypatch):
    now = datetime.now(timezone.utc)
    rows = [{"observation_date": now.date().isoformat()}]
    key = refresh.digest(refresh.pack(rows))
    stamp = (now - timedelta(days=1)).isoformat()
    proof = [[key, key, "a" * 40, stamp, source.SOURCE_NAME, source.SOURCE_URL]]
    ok = [["1", "1", "1", "true"]]
    monkeypatch.setattr(refresh, "install", Mock())
    monkeypatch.setattr(refresh, "statement", Mock(side_effect=[ok, [], ok, proof]))
    with pytest.raises(ValueError, match="originating"):
        refresh.publish(rows, now.isoformat(), "a" * 40)


@pytest.mark.parametrize("status,length", [(206, "2"), (200, "20")])
def test_incomplete_history_metadata_is_not_accepted(monkeypatch, status, length):
    from io import BytesIO

    response = BytesIO(b"{}")
    response.status = status
    response.headers = Message()
    response.headers["Content-Length"] = length
    monkeypatch.setattr(publish_history.history, "_open", Mock(return_value=response))
    with pytest.raises(ValueError):
        publish_history.history._metadata(publish_history.history.SOURCE_URL)
