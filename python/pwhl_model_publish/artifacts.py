"""Release-asset uploads via the gh CLI (copied from cfb_model_publish, pattern path only)."""

from __future__ import annotations

import subprocess
from pathlib import Path

from sportsdataverse.release import upload_release_sidecars

GH_TIMEOUT_SECONDS = 300

# Release-notes body used when auto-creating a missing release. Keyed by tag;
# falls back to a generic note for any other tag.
_RELEASE_BODY = {
    "pwhl_xg_pbp": (
        "PWHL xG-enriched shots, one row per on-net shot per season: identity, "
        "rink-feet geometry (distance/angle), strength context, outcome, and a "
        "coordinate-logistic xG with per-strength Platt calibration. Built by "
        "sdv-py `pwhl_shot_xg()` over the committed play-by-play; the model is "
        "re-fit on all pooled seasons each publish."
    ),
}


#: Release sidecar metadata: the loader a consumer reads each tag through.
#: R's sportsdataverse_save() writes this as package_function.txt/.json beside
#: every published asset; this publisher dropped it along with the timestamp
#: pair. Model tags with no loader fall back to naming this producer -- the
#: convention the ncaa_*_rapm tags already carry on their published sidecars.
PKG_FUNCTION: dict[str, str] = {
    "pwhl_xg_pbp": "sportsdataverse.pwhl.load_pwhl_xg_pbp()",
}
_PRODUCER = "python/pwhl_model_publish/artifacts.py"


def _gh_runner(args: list) -> None:
    """The analytics publisher's ``gh``, which repeats an upload that GitHub answers with a 5xx."""
    from pwhl_model_publish.analytics import _gh

    _gh(args)


def _gh_release_exists(tag: str, repo: str) -> bool:
    """True if a GitHub release for ``tag`` already exists on ``repo``.

    Asks REST, not ``gh release view``, which can say "release not found" of a release that exists
    when the request limit is spent. Only a 404 means missing; anything else raises.
    """
    r = subprocess.run(
        ["gh", "api", f"repos/{repo}/releases/tags/{tag}", "--silent"],
        capture_output=True,
        text=True,
        timeout=GH_TIMEOUT_SECONDS,
    )
    if r.returncode == 0:
        return True
    if "HTTP 404" in r.stderr:
        return False
    raise RuntimeError(f"could not check release {tag} on {repo}: {r.stderr.strip()}")


def upload_artifacts(
    artifacts_dir,
    tag: str,
    repo: str,
    *,
    pattern: str,
    dry_run: bool = False,
    runner=None,
    exists_check=None,
) -> dict:
    """Upload ``artifacts_dir.glob(pattern)`` (sorted) to the ``tag`` release.

    The release is created if it does not already exist (``gh release upload``
    does not create one), so a single call is self-sufficient. Uploads are one
    ``gh release upload`` per file with ``--clobber`` -- never a multi-file
    glob, which silently drops large assets. ``runner`` and ``exists_check``
    are injectable for hermetic testing.
    """
    run = runner or _gh_runner
    exists = exists_check or _gh_release_exists
    files = sorted(Path(artifacts_dir).glob(pattern))
    created_release = False
    if dry_run:
        print(f"[dry-run] would ensure release {repo}:{tag} exists")
    elif not exists(tag, repo):
        body = _RELEASE_BODY.get(tag, f"{tag} (auto-created by pwhl_model_publish).")
        run(["release", "create", tag, "--repo", repo, "--title", tag, "--notes", body])
        created_release = True
    uploaded = 0
    for f in files:
        if dry_run:
            print(f"[dry-run] would upload {f} -> {repo}:{tag}")
            continue
        run(["release", "upload", tag, str(f), "--repo", repo, "--clobber"])
        uploaded += 1
    # stamp LAST so the timestamp describes a finished upload, and only when
    # something actually uploaded -- a stamp on a no-op run would claim data
    # moved when it did not
    if uploaded:
        upload_release_sidecars(
            tag, runner=run, pkg_function=PKG_FUNCTION.get(tag, _PRODUCER), repo=repo
        )
    return {
        "uploaded": uploaded,
        "files": [str(f) for f in files],
        "tag": tag,
        "created_release": created_release,
    }
