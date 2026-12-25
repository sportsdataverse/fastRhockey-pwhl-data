"""The release sidecars R's sportsdataverse_save() attaches to every tag.

The model publisher hand-rolled ``gh release upload`` and never wrote them, so
its tags carry no timestamp -- a consumer has no way to tell whether the
artifacts moved since they last downloaded.
"""

import json
from pathlib import Path

from pwhl_model_publish.artifacts import _PRODUCER, PKG_FUNCTION, upload_artifacts

SIDECAR_NAMES = [
    "timestamp.txt",
    "timestamp.json",
    "package_function.txt",
    "package_function.json",
]
TAG = "pwhl_xg_pbp"


def _seed(tmp_path):
    (tmp_path / "pwhl_xg_pbp_2025.parquet").write_bytes(b"x")
    return tmp_path


def test_upload_stamps_the_tag_last(tmp_path):
    calls: list[list[str]] = []

    upload_artifacts(
        _seed(tmp_path),
        TAG,
        "sportsdataverse/sportsdataverse-data",
        pattern="pwhl_xg_pbp_*.*",
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )

    names = [Path(c[3]).name for c in calls if c[:2] == ["release", "upload"]]
    assert names[-4:] == SIDECAR_NAMES
    assert len(names) > 4, "the data asset itself must still upload"
    assert all(c[2] == TAG and c[-1] == "--clobber" for c in calls)


def test_nothing_uploaded_means_no_stamp(tmp_path):
    """A run that published nothing must not move the timestamp."""
    calls: list[list[str]] = []

    upload_artifacts(
        tmp_path,
        TAG,
        "r/r",
        pattern="pwhl_xg_pbp_*.*",
        runner=lambda args: calls.append(args),
        exists_check=lambda tag, repo: True,
    )

    assert not any(c[:2] == ["release", "upload"] for c in calls)


def test_sidecars_carry_a_name_and_a_timestamp(tmp_path):
    seen: dict[str, str] = {}

    def _runner(argv: list[str]) -> None:
        # read inside the runner: the temp dir is cleaned up behind the upload
        path = Path(argv[3])
        if path.name.startswith(("timestamp.", "package_function.")):
            seen[path.name] = path.read_text()

    upload_artifacts(
        _seed(tmp_path),
        TAG,
        "r/r",
        pattern="pwhl_xg_pbp_*.*",
        runner=_runner,
        exists_check=lambda tag, repo: True,
    )

    expected = PKG_FUNCTION.get(TAG, _PRODUCER)
    assert seen["package_function.txt"].strip() == expected
    assert json.loads(seen["package_function.json"])["package_function"] == expected
    assert json.loads(seen["timestamp.json"])["last_updated"].strip()


def test_only_a_404_means_the_release_is_missing(monkeypatch):
    import subprocess

    import pytest
    from pwhl_model_publish import artifacts

    # gh release view says "release not found" at the request limit too, so REST is asked instead
    answers = {
        "gh: Not Found (HTTP 404)": False,
        "gh: API rate limit exceeded for user ID 1. (HTTP 403)": None,
        "release not found": None,
        "": None,
    }
    for err, want in answers.items():
        monkeypatch.setattr(
            artifacts.subprocess, "run", lambda a, **k: subprocess.CompletedProcess(a, 1, "", err)
        )
        if want is None:
            with pytest.raises(RuntimeError, match="could not check release t on o/r"):
                artifacts._gh_release_exists("t", "o/r")
        else:
            assert artifacts._gh_release_exists("t", "o/r") is want
    monkeypatch.setattr(
        artifacts.subprocess, "run", lambda a, **k: subprocess.CompletedProcess(a, 0, "", "")
    )
    assert artifacts._gh_release_exists("t", "o/r") is True
