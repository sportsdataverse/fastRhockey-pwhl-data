"""Two publishers, one set of tags (NM-0295): GitHub Actions and the droplet.

The guard in publish.skip_reason decides per asset: identical bytes are a no-op,
and an asset the other publisher uploaded after this run started is never
clobbered. These tests drive publish_season through a fake ``gh`` holding a
release's asset list.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pwhl_data_build import publish
from pwhl_data_build.config import OUTPUTS

KEY, (PREFIX, TAG) = next(iter(OUTPUTS.items()))
NAME = f"{PREFIX}_2027.parquet"
RUN_STARTED = datetime(2026, 12, 12, 8, 0, tzinfo=timezone.utc)


class _Res:
    def __init__(self, rc: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.returncode = rc
        self.stdout = stdout
        self.stderr = stderr or ("boom" if rc else "")


def _stage(tmp_path: Path, payload: bytes = b"new build", built_at: datetime | None = None) -> Path:
    """A compiled file, built a minute into the run unless ``built_at`` says otherwise."""
    path = tmp_path / KEY / "parquet" / NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    ts = (built_at or RUN_STARTED.replace(minute=1)).timestamp()
    os.utime(path, (ts, ts))
    return path


def _fake_gh(monkeypatch, assets: list[dict] | None, api_err: str = "HTTP 404: Not Found") -> list[list[str]]:
    """``gh api`` returns ``assets`` (None = fails with ``api_err``); uploads are recorded."""
    calls: list[list[str]] = []

    def run(args, timeout=600):
        calls.append(args)
        if args[0] == "api":
            return _Res(1, stderr=api_err) if assets is None else _Res(0, json.dumps(assets))
        return _Res(0)

    monkeypatch.setattr(publish, "_run", run)
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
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
    calls = _fake_gh(
        monkeypatch,
        [
            {"name": NAME, "updated_at": "2026-12-01T00:00:00Z", "digest": digest},
            {"name": "timestamp.json", "updated_at": "2026-12-01T00:00:05Z", "digest": None},
        ],
    )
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
    assert sum(c[0] == "api" for c in calls) == 1  # a 404 is an answer: not retried


def test_remote_uploaded_in_the_run_start_second_is_kept(tmp_path, monkeypatch) -> None:
    """run_started is whole seconds, so an upload stamped that same second may be newer."""
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T08:00:00Z", "digest": "sha256:other"}])
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []


def test_asset_list_is_reread_before_each_upload(tmp_path, monkeypatch) -> None:
    """The other publisher can land an asset between two of ours on the same tag."""
    first = _stage(tmp_path)
    second = tmp_path / KEY / "rds" / NAME.replace(".parquet", ".rds")
    second.parent.mkdir(parents=True, exist_ok=True)
    second.write_bytes(b"new rds")
    ts = first.stat().st_mtime
    os.utime(second, (ts, ts))
    lists = iter(
        [
            [],  # before the parquet: nothing there
            [{"name": second.name, "updated_at": "2026-12-12T08:05:00Z", "digest": "sha256:other"}],
        ]
    )
    calls: list[list[str]] = []

    def run(args, timeout=600):
        calls.append(args)
        return _Res(0, json.dumps(next(lists))) if args[0] == "api" else _Res(0)

    monkeypatch.setattr(publish, "_run", run)
    done = publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED)
    assert done == [(TAG, NAME)]  # the rds the other publisher landed mid-tag is kept


def test_gh_failure_other_than_404_raises(tmp_path, monkeypatch) -> None:
    """Reading a 401/5xx as "tag missing" skipped every upload and exited 0."""
    _stage(tmp_path)
    calls = _fake_gh(monkeypatch, None, api_err="HTTP 401: Bad credentials")
    with pytest.raises(RuntimeError, match="Bad credentials"):
        publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED)
    assert sum(c[0] == "api" for c in calls) == 3  # retried before giving up
    assert _uploaded(calls) == []


def test_file_not_rebuilt_this_run_is_never_published(tmp_path, monkeypatch) -> None:
    """A failed stage leaves last night's file; it must not overwrite anything."""
    _stage(tmp_path, built_at=RUN_STARTED.replace(hour=7))
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T07:30:00Z", "digest": "sha256:other"}])
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []


def test_dry_run_lists_only_what_the_run_rebuilt(tmp_path) -> None:
    """A run of one family leaves the other families' checked-out files on disk."""
    _stage(tmp_path, built_at=RUN_STARTED.replace(hour=7))
    assert publish.publish_season(tmp_path, 2027, dry_run=True, run_started=RUN_STARTED) == []
    assert [n for _, n in publish.publish_season(tmp_path, 2027, dry_run=True)] == [NAME]
    _stage(tmp_path)  # built 08:01, by this run
    assert [n for _, n in publish.publish_season(tmp_path, 2027, dry_run=True, run_started=RUN_STARTED)] == [NAME]


def test_file_touched_in_the_run_start_second_is_not_a_build(tmp_path, monkeypatch) -> None:
    """A pull in the same whole second as RUN_STARTED leaves a fractional mtime past it."""
    _stage(tmp_path, built_at=RUN_STARTED.replace(microsecond=700_000))
    calls = _fake_gh(monkeypatch, [])
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []


def test_no_run_start_falls_back_to_the_file_mtime(tmp_path) -> None:
    path = _stage(tmp_path)  # built 08:01
    assert publish.skip_reason(path, {"updated_at": "2026-12-12T08:02:00Z", "digest": None}, None)
    assert publish.skip_reason(path, {"updated_at": "2026-12-12T08:00:30Z", "digest": None}, None) is None


def test_cli_passes_the_run_start_through(tmp_path, monkeypatch) -> None:
    import pwhl_data_17_publish as cli

    _stage(tmp_path)
    epoch = int(RUN_STARTED.timestamp())
    calls = _fake_gh(monkeypatch, [{"name": NAME, "updated_at": "2026-12-12T08:00:01Z", "digest": None}])
    assert cli.main(["-s", "2027", "--out-dir", str(tmp_path), "--run-started", str(epoch)]) == 0
    assert _uploaded(calls) == []  # one second after the run start: the other publisher's


def test_upload_retries_a_transient_failure(monkeypatch) -> None:
    results = iter([_Res(1, stderr="HTTP 502: Server Error"), _Res(0)])
    monkeypatch.setattr(publish, "_run", lambda args, timeout=600: next(results))
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    publish._upload(["release", "upload", TAG, NAME], NAME, TAG)  # no raise
    assert next(results, None) is None


def test_upload_retries_a_404_and_a_timeout(monkeypatch) -> None:
    """A 404 mid --clobber (asset deleted by the other publisher) and a hung gh both retry."""
    import subprocess

    seq = iter(["404", "timeout", "ok"])

    def run(args, timeout=600):
        step = next(seq)
        if step == "timeout":
            raise subprocess.TimeoutExpired(args, timeout)
        return _Res(1, stderr="HTTP 404: Not Found") if step == "404" else _Res(0)

    monkeypatch.setattr(publish, "_run", run)
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    publish._upload(["release", "upload", TAG, NAME], NAME, TAG)  # no raise
    assert next(seq, None) is None


def test_upload_raises_once_retries_run_out(monkeypatch) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(publish, "_run", lambda args, timeout=600: (calls.append(args), _Res(1))[1])
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="upload failed"):
        publish._upload(["release", "upload", TAG, NAME], NAME, TAG)
    assert len(calls) == 3


def test_retry_rechecks_the_remote_before_clobbering(tmp_path, monkeypatch) -> None:
    """The other publisher can land a newer asset while we back off from a failed upload."""
    _stage(tmp_path)
    lists = iter([[], [{"name": NAME, "updated_at": "2026-12-12T08:03:00Z", "digest": "sha256:other"}], []])
    calls: list[list[str]] = []

    def run(args, timeout=600):
        calls.append(args)
        if args[0] == "api":
            return _Res(0, json.dumps(next(lists)))
        return _Res(1, stderr="HTTP 502: Server Error")  # the one upload attempt fails

    monkeypatch.setattr(publish, "_run", run)
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert len(_uploaded(calls)) == 1  # no retry over the newer asset


def test_rerun_repairs_sidecars_a_crash_left_behind(tmp_path, monkeypatch) -> None:
    """Data landed, the stamp did not: the rerun skips the data but restamps."""
    path = _stage(tmp_path)
    digest = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    calls = _fake_gh(
        monkeypatch,
        [
            {"name": NAME, "updated_at": "2026-12-12T08:02:00Z", "digest": digest},
            {"name": "timestamp.json", "updated_at": "2026-12-11T08:02:00Z", "digest": None},
        ],
    )
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert "timestamp.json" in _uploaded(calls) and NAME not in _uploaded(calls)


def test_consistent_no_op_run_does_not_restamp(tmp_path, monkeypatch) -> None:
    path = _stage(tmp_path)
    digest = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    calls = _fake_gh(
        monkeypatch,
        [
            {"name": NAME, "updated_at": "2026-12-12T08:02:00Z", "digest": digest},
            {"name": "timestamp.json", "updated_at": "2026-12-12T08:02:05Z", "digest": None},
        ],
    )
    assert publish.publish_season(tmp_path, 2027, run_started=RUN_STARTED) == []
    assert _uploaded(calls) == []
