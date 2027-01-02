"""Publish season datasets to the ``pwhl_*`` releases on ``sportsdataverse-data``.

Python port of ``pwhl_data_creation.R``'s ``.upload_to_release`` — a thin
``gh release upload --clobber`` wrapper. All three released formats
(parquet + rds + csv) ship to the tag; the release is the distribution channel,
so rds/csv are not committed to this repo.

Release tags must pre-exist (R behaviour: warn + skip rather than auto-create),
so a typo in a tag never silently creates a stray release.

Two publishers write these tags: GitHub Actions ``daily_pwhl_python.yml`` and the
sdv-data droplet's ``scripts/daily_pwhl_python_processor.sh`` (owner, NM-0295).
Each upload is compare-before-upload against the tag's current asset list:

* same sha256 as the remote asset -> skip (re-runs are no-ops);
* remote asset uploaded after this run started -> skip. The other run may have
  read newer raw than this one did, so it is treated as the newer build;
* otherwise upload with ``--clobber``. The remote landed before this run began,
  so the run that built it read raw before this one did: ours is at least as new.
"""

from __future__ import annotations

import hashlib
import json
import logging
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sportsdataverse.release import upload_release_sidecars

from pwhl_data_build.config import OUTPUTS, SCHEDULE_MASTER_STEMS

log = logging.getLogger(__name__)

_REPO = "sportsdataverse/sportsdataverse-data"
_RELEASE_EXTS: tuple[str, ...] = ("parquet", "rds", "csv")
_SIDECAR_PREFIXES: tuple[str, ...] = ("timestamp.", "package_function.")

#: Release sidecar metadata. Every published tag carries package_function.txt/.json
#: naming the loader a consumer reads it through -- the half of R's
#: sportsdataverse_save() this port dropped. Each value is the exact string the
#: R producer already published to that tag (read back off the release assets),
#: so re-stamping from Python does not change what a consumer sees. Spelled out
#: rather than derived from the tag: these are consumer-facing strings, and a
#: future tag whose loader breaks the naming pattern would otherwise ship a name
#: that does not resolve.
PKG_FUNCTION: dict[str, str] = {
    "pwhl_game_info": "fastRhockey::load_pwhl_game_info()",
    "pwhl_game_rosters": "fastRhockey::load_pwhl_game_rosters()",
    "pwhl_goalie_boxscores": "fastRhockey::load_pwhl_goalie_boxscores()",
    "pwhl_officials": "fastRhockey::load_pwhl_officials()",
    "pwhl_pbp": "fastRhockey::load_pwhl_pbp()",
    "pwhl_rosters": "fastRhockey::load_pwhl_rosters()",
    "pwhl_schedules": "fastRhockey::load_pwhl_schedules()",
    "pwhl_transactions": "sportsdataverse.pwhl.load_pwhl_transactions()",
    "pwhl_injured_reserve": "sportsdataverse.pwhl.load_pwhl_injured_reserve()",
    "pwhl_penalty_summary": "fastRhockey::load_pwhl_penalty_summary()",
    "pwhl_player_boxscores": "fastRhockey::load_pwhl_player_boxscores()",
    "pwhl_scoring_summary": "fastRhockey::load_pwhl_scoring_summary()",
    "pwhl_shifts": "fastRhockey::load_pwhl_shifts()",
    "pwhl_shootout": "fastRhockey::load_pwhl_shootout()",
    "pwhl_shots_by_period": "fastRhockey::load_pwhl_shots_by_period()",
    "pwhl_skater_boxscores": "fastRhockey::load_pwhl_skater_boxscores()",
    "pwhl_team_boxscores": "fastRhockey::load_pwhl_team_boxscores()",
    "pwhl_three_stars": "fastRhockey::load_pwhl_three_stars()",
}


def _run(args: list[str], timeout: int = 600) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["gh", *args], capture_output=True, text=True, timeout=timeout, check=False
    )


def _gh(args: list[str], attempts: int = 3, *, final_404: bool = False) -> subprocess.CompletedProcess:
    """``gh`` with retries, like R's ``purrr::insistently``.

    A 502 in the middle of ``--clobber`` (run 48916091050) can delete the old
    asset and fail the new one, leaving the tag without it. ``final_404``: a 404
    is an answer (no such tag) and returns at once; for an upload it is a fault
    worth retrying (the other publisher deleted the asset our --clobber targeted).
    """
    for attempt in range(1, attempts + 1):
        try:
            res = _run(args)
        except subprocess.TimeoutExpired as exc:
            res = subprocess.CompletedProcess(exc.cmd, 1, "", f"timed out after {exc.timeout}s")
        if res.returncode == 0 or (final_404 and _is_404(res)):
            return res
        if attempt < attempts:
            time.sleep(10 * attempt)
    return res


def _is_404(res: subprocess.CompletedProcess) -> bool:
    return "HTTP 404" in (res.stderr or "")


def release_assets(tag: str, repo: str = _REPO) -> dict[str, dict] | None:
    """Asset name -> ``{updated_at, digest}`` on a release, or None if the tag is missing.

    Any other ``gh`` failure (auth, rate limit, 5xx) raises: reading it as a
    missing tag would skip every upload and still exit 0. The release object
    lists every asset (830 on nba_stats_synergy, same as the paginated endpoint).
    """
    res = _gh(
        ["api", f"repos/{repo}/releases/tags/{tag}", "--jq", "[.assets[] | {name, updated_at, digest}]"],
        final_404=True,
    )
    if res.returncode != 0:
        if _is_404(res):
            return None
        raise RuntimeError(f"gh api could not list {repo}@{tag}: {res.stderr.strip()}")
    return {a["name"]: a for a in json.loads(res.stdout or "[]")}


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _not_rebuilt(path: Path, run_started: datetime | None) -> bool:
    """Whether ``path`` was already there when the run began (never, when the run gives no start)."""
    built = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    # run_started is whole seconds, so a file checked out or pulled later in that
    # same second still looks newer; a real build takes longer than a second
    return run_started is not None and built < run_started + timedelta(seconds=1)


def skip_reason(path: Path, remote: dict | None, run_started: datetime | None) -> str | None:
    """Why ``path`` must not overwrite ``remote`` (None = upload it).

    ``run_started`` is when this publisher's run began, before it read any raw
    input. A file older than that was not built by this run (a stage failed and
    left last night's copy, or git checked it out) and is never published. None
    falls back to the file's mtime (a manual publish of a tree built earlier).

    Times compare as GitHub's clock (``updated_at``) against this host's (NTP on
    the droplet and the runners); ``>=`` because ``run_started`` is whole seconds.

    shortcut: the asset list is read right before each upload, so only an upload
    by the other publisher in the seconds between that read and ours still
    clobbers; a lock across GitHub Actions and the droplet would close it, if it
    ever bites.
    """
    built = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    if _not_rebuilt(path, run_started):
        return "not rebuilt by this run"
    if remote is None:
        return None
    if remote.get("digest") and remote["digest"] == _sha256(path):
        return "unchanged"
    remote_at = datetime.fromisoformat(remote["updated_at"].replace("Z", "+00:00"))
    if remote_at >= (run_started or built):
        return f"remote uploaded {remote['updated_at']}, after this run started"
    return None


def _upload(args: list[str], what: str, tag: str) -> None:
    """One ``gh release upload`` -- the chokepoint the sidecar stamp shares."""
    res = _gh(args)
    if res.returncode != 0:
        raise RuntimeError(f"gh release upload failed for {what} -> {tag}: {res.stderr.strip()}")


def _sidecars_stale(assets: dict[str, dict]) -> bool:
    """A data asset landed after the tag's timestamp.json (or it is missing).

    A run that died between its last data upload and the stamp leaves this; the
    rerun skips every asset as unchanged and would otherwise never repair it.
    """
    data = [a["updated_at"] for n, a in assets.items() if not n.startswith(_SIDECAR_PREFIXES) and a["updated_at"]]
    if not data:
        return False
    stamp = assets.get("timestamp.json")
    return stamp is None or stamp["updated_at"] < max(data)  # ISO-8601 Z strings sort as times


def _publish_one(path: Path, tag: str, repo: str, run_started: datetime | None, attempts: int = 3) -> str | None:
    """Upload ``path`` if ``skip_reason`` allows, re-checking before every retry.

    Returns "uploaded", the skip reason, or None if the tag is missing. The
    check is inside the retry loop: the other publisher may land a newer asset
    while we back off, and a retry must not clobber it.
    """
    for attempt in range(1, attempts + 1):
        # read per file, not per tag: the other publisher may upload mid-tag
        assets = release_assets(tag, repo)
        if assets is None:
            log.warning("release tag %s missing on %s — skipping %s", tag, repo, path.name)
            return None
        reason = skip_reason(path, assets.get(path.name), run_started)
        if reason:
            print(f"skip {path.name} -> {tag}: {reason}")
            return reason
        res = _gh(["release", "upload", tag, str(path), "--repo", repo, "--clobber"], attempts=1)
        if res.returncode == 0:
            return "uploaded"
        if attempt < attempts:
            time.sleep(10 * attempt)
    raise RuntimeError(f"gh release upload failed for {path.name} -> {tag}: {res.stderr.strip()}")


def publish_season(
    out_dir: str | Path,
    season_year: int,
    *,
    repo: str = _REPO,
    dry_run: bool = False,
    run_started: datetime | None = None,
) -> list[tuple[str, str]]:
    """Upload every present ``{prefix}_{season}.{parquet,rds,csv}`` to its tag.

    The schedules key also ships the cross-season master files the schedules stage
    writes beside the season file (``SCHEDULE_MASTER_STEMS``). Assets the remote
    already holds, or holds newer, are skipped (``skip_reason``).
    """
    out = Path(out_dir)
    done: list[tuple[str, str]] = []
    for key, (prefix, tag) in OUTPUTS.items():
        uploaded = 0
        unchanged = False
        stems = [f"{prefix}_{season_year}", *(SCHEDULE_MASTER_STEMS if key == "schedules" else ())]
        for stem, ext in ((st, ext) for st in stems for ext in _RELEASE_EXTS):
            path = out / key / ext / f"{stem}.{ext}"
            if not path.exists():
                continue
            if dry_run:
                if _not_rebuilt(path, run_started):
                    continue
                print(f"[dry-run] {path.name} -> {repo}@{tag}")
                done.append((tag, path.name))
                continue
            outcome = _publish_one(path, tag, repo, run_started)
            unchanged = unchanged or outcome == "unchanged"
            if outcome == "uploaded":
                uploaded += 1
                done.append((tag, path.name))
        # our own bytes already on the tag + nothing uploaded: an earlier run of
        # this build may have died before its stamp. This can also restamp over the
        # other publisher's upload whose stamp is still in flight: harmless, both
        # stamps say "now".
        stale = False
        if unchanged and not uploaded:
            assets = release_assets(tag, repo)
            stale = assets is not None and _sidecars_stale(assets)
        # stamp LAST so the timestamp describes a finished upload, and only when
        # something uploaded or an earlier run died before its stamp -- a stamp on
        # a consistent no-op run would claim data moved when it did not
        if uploaded or stale:
            upload_release_sidecars(
                tag,
                runner=lambda args, _tag=tag: _upload(args, Path(args[3]).name, _tag),
                pkg_function=PKG_FUNCTION.get(tag),
                repo=repo,
            )
    return done
