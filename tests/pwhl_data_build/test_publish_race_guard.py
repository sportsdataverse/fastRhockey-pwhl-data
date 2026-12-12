"""Two publishers, one set of tags (NM-0295): GitHub Actions and the droplet.

The guard in publish.skip_reason decides per asset: identical bytes are a no-op,
and an asset the other publisher uploaded after this run started is never
clobbered. These tests drive publish_season through a fake ``gh`` holding a
release's asset list.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from pwhl_data_build import publish
from pwhl_data_build.config import OUTPUTS

KEY, (PREFIX, TAG) = next(iter(OUTPUTS.items()))
NAME = f"{PREFIX}_2027.parquet"
RUN_STARTED = datetime(2026, 12, 12, 8, 0, tzinfo=timezone.utc)


class _Res:
    def __init__(self, rc: int = 0, stdout: str = "") -> None:
        self.returncode = rc
        self.stdout = stdout
        self.stderr = "boom" if rc else ""


def _stage(tmp_path: Path, payload: bytes = b"new build") -> Path:
    path = tmp_path / KEY / "parquet" / NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _fake_gh(monkeypatch, assets: list[dict] | None) -> list[list[str]]:
    """``gh api`` returns ``assets`` (None = tag missing); uploads are recorded."""
    calls: list[list[str]] = []

    def run(args, timeout=600):
        calls.append(args)
        if args[0] == "api":
            return _Res(1) if assets is None else _Res(0, json.dumps(assets))
        return _Res(0)

    monkeypatch.setattr(publish, "_run", run)
    return calls


def _uploaded(calls: list[list[str]]) -> list[str]:
    return [Path(c[3]).name for c in calls if c[:2] == ["release", "upload"]]


def test_newer_remote_asset_is_not_clobbered(tmp_path, monkeypatch) -> None:
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T08:05:00Z", "digest": "sha256:other"}])
    done = publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED)
    assert done == []
    assert _uploaded(calls) == []  # not the asset, and no sidecar stamp either


def test_older_remote_asset_is_replaced(tmp_path, monkeypatch) -> None:
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T07:59:59Z", "digest": "sha256:other"}])
    done = publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED)
    assert done == [(TAG, NAME)]
    assert _uploaded(calls)[0] == NAME
    upload = next(c for c in calls if c[:2] == ["release", "upload"])
    assert upload[2] == TAG and upload[-1] == "--clobber"


def test_identical_asset_is_a_no_op_even_when_older(tmp_path, monkeypatch) -> None:
    path = _stage(tmp_path)
    digest = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-01T00:00:00Z", "digest": digest}])
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []


def test_asset_new_to_the_tag_uploads(tmp_path, monkeypatch) -> None:
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, [])
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == [(TAG, NAME)]
    assert _uploaded(calls)[0] == NAME


def test_missing_tag_skips_without_uploading(tmp_path, monkeypatch) -> None:
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, None)
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []


def test_no_run_start_falls_back_to_the_file_mtime(tmp_path) -> None:
    path = _stage(tmp_path)
    mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    later = datetime.fromtimestamp(mtime.timestamp() + 60, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert publish.skip_reason(path, {"updated_at": later, "digest": None}, None)
    assert publish.skip_reason(path, {"updated_at": "2000-01-01T00:00:00Z", "digest": None}, None) is None


def test_cli_passes_the_run_start_through(tmp_path, monkeypatch) -> None:
    import pwhl_data_17_publish as cli

    _stage(tmp_path)
    epoch = int(RUN_STARTED.timestamp())
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T08:00:01Z", "digest": None}])
    assert cli.main(["-s", "2027", "--out-dir", str(tmp_path), "--run-started", str(epoch)]) == 0
    assert _uploaded(calls) == []  # one second after the run start: the other publisher's


def test_upload_retries_a_transient_failure(monkeypatch) -> None:
    results = iter([_Res(1), _Res(0)])
    monkeypatch.setattr(publish, "_run", lambda args, timeout=600: next(results))
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    publish._upload(["release", "upload", TAG, NAME], NAME, TAG)  # no raise
    assert next(results, None) is None
