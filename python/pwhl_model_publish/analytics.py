"""Build the sportsdataverse-py PWHL analytics and publish one sportsdataverse-data release per analytic.

The PWHL twin of fastRhockey-nhl-data's ``nhl_data_build.analytics_publish``, with the same release
design (ClaudeCowork ``notes/2026-11-30-fastRhockey-analytics-port-plan.md``, "Release design"): one
tag per analytic, named after the sdv-py function; ``{tag}_{season}.{rds,csv,parquet}``; and
``{tag}_manifest.json`` (sdv-py commit, this repo's commit, per-season row count and sha256 of each
file). The season files go up first, then the ``timestamp``/``package_function`` sidecars, then the
manifest: a season it does not name is uploaded again, so a stopped run is finished by the next.
Every table is computed by sportsdataverse-py's public function, never here.

Families (``--only``):

* ``impact`` -- ``pwhl_special_teams_value``, one row per skater-season, over ``load_pwhl_pbp`` +
  ``load_pwhl_shifts`` (the shim adapts the HockeyTech frames itself).
* ``pregame`` -- for every game date ``d``: ``pwhl_team_ratings(season, as_of_date=d)`` (games
  strictly before ``d``; the xG proxy is re-fit on those games too) is the date's snapshot, and
  ``pwhl_predict_games`` prices the games on ``d`` from it. The first game date has no snapshot.
* ``upcoming`` -- ``pwhl_upcoming_predictions``: the games of the season still to be played, as of today
  (US Eastern), from ratings of the games already published. The one family that calls HockeyTech (the
  season list and the season's schedule). Only the season being played: a past season has no such games.
  When the last game is played its file goes to zero rows, so nobody reads old games as upcoming.

Held: ``pwhl_goalie_gsax`` (waits for sdv-py#1435: the partial skips the HockeyTech adapter), the
RAPM-derived tables, the microstat tables (no api-web-contract PWHL pbp), and ``pwhl_player_props``
(it pins ``team_ratings=pwhl_team_ratings``, so a per-date as-of snapshot cannot be passed in; a
props table from it would price each game with ratings that include that game). PWHL has no EDGE feed.

Usage (from ``python/``)::

    python -m pwhl_model_publish analytics --list
    python -m pwhl_model_publish analytics --seasons 2025                     # build into out/analytics
    python -m pwhl_model_publish analytics --seasons 2024:2026 --upload --dry-run
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import importlib.metadata
import json
import re
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
from pwhl_data_build.io import RDS_CLASS
from sportsdataverse._rds import write_rds
from sportsdataverse.release import upload_release_sidecars

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO = "sportsdataverse/sportsdataverse-data"
FIRST_SEASON = 2024
FORMATS = ("rds", "csv", "parquet")  # parquet last: a matching parquet means its siblings finished
PRODUCER = "python/pwhl_model_publish/analytics.py"
#: the R loader that reads each tag, for its ``package_function`` sidecar
PKG_FUNCTION: dict[str, str] = {
    t: f"fastRhockey::load_{t}()"
    for t in ("pwhl_special_teams_value", "pwhl_team_ratings", "pwhl_game_predictions", "pwhl_upcoming_predictions")
}
GH_TIMEOUT_SECONDS = 600

_RAPM_HOLD = "held: RAPM-derived; waits for the sdv-py RAPM fixes (grouped CV folds, exact ridge solve)"
_WEB_PBP_BLOCK = "blocked: needs api-web (Task-0.1) pbp; sdv-py has no PWHL source or converter yet"


@dataclasses.dataclass(frozen=True)
class Analytic:
    tag: str
    family: str
    function: str
    grain: str
    blocked: str | None = None


ANALYTICS: tuple[Analytic, ...] = (
    Analytic("pwhl_special_teams_value", "impact", "pwhl.pwhl_player_impact.pwhl_special_teams_value", "skater-season"),
    Analytic(
        "pwhl_goalie_gsax",
        "impact",
        "pwhl.pwhl_player_impact.pwhl_goalie_gsax",
        "goalie-season",
        blocked="held: waits for sportsdataverse-py#1435 (pwhl_goalie_gsax skips the HockeyTech adapter)",
    ),
    Analytic("pwhl_skater_rapm", "impact", "pwhl.pwhl_player_impact.pwhl_skater_rapm", "skater-season", _RAPM_HOLD),
    Analytic("pwhl_unit_ratings", "impact", "pwhl.pwhl_player_impact.pwhl_unit_ratings", "unit-season", _RAPM_HOLD),
    Analytic("pwhl_skater_war", "impact", "pwhl.pwhl_player_impact.pwhl_skater_war", "skater-season", _RAPM_HOLD),
    Analytic(
        "pwhl_expected_assists",
        "microstat",
        "nhl.pwhl_microstat.pwhl_expected_assists",
        "player-season",
        _WEB_PBP_BLOCK,
    ),
    Analytic(
        "pwhl_faceoff_value", "microstat", "nhl.pwhl_microstat.pwhl_faceoff_value", "player-season", _WEB_PBP_BLOCK
    ),
    Analytic(
        "pwhl_penalty_value", "microstat", "nhl.pwhl_microstat.pwhl_penalty_value", "player-season", _WEB_PBP_BLOCK
    ),
    Analytic(
        "pwhl_zone_transitions",
        "microstat",
        "nhl.pwhl_microstat.pwhl_zone_transitions",
        "player-season",
        _WEB_PBP_BLOCK,
    ),
    Analytic("pwhl_team_ratings", "pregame", "pwhl.pwhl_team_ratings.pwhl_team_ratings", "team x game date (as-of)"),
    Analytic("pwhl_game_predictions", "pregame", "pwhl.pwhl_market.pwhl_predict_games", "game (pregame)"),
    Analytic(
        "pwhl_upcoming_predictions", "upcoming", "pwhl.pwhl_market.pwhl_upcoming_predictions", "game still to be played"
    ),
    Analytic(
        "pwhl_player_props",
        "pregame",
        "pwhl.pwhl_player_props.pwhl_player_props",
        "player x game x stat (pregame)",
        blocked="held: pwhl_player_props pins team_ratings=pwhl_team_ratings, so no per-date as-of snapshot can be "
        "passed; needs a team_ratings override in sdv-py",
    ),
)
BY_TAG = {a.tag: a for a in ANALYTICS}
FAMILIES = ("impact", "pregame", "upcoming")


def season_being_played(today: date | None = None) -> int:
    """The END year of the season on the calendar, turning over in August as pwhl_analytics.yml does."""
    today = today or datetime.now(timezone.utc).date()
    return today.year + (today.month >= 8)


def hold_reason(a: Analytic, season: int) -> str | None:
    """Why *a* may not be built or published for *season*; ``None`` when it may."""
    if a.blocked:
        return a.blocked
    if season < FIRST_SEASON:
        return f"PWHL starts in {FIRST_SEASON}"
    if a.family == "upcoming" and season != season_being_played():
        return "only the season being played has games to come"
    return None


# ----------------------------------------------------------------------------- inputs


class SeasonInputs:
    """The sdv-py PWHL loaders, memoized per season."""

    NAMES = ("load_pwhl_pbp", "load_pwhl_shifts", "load_pwhl_schedules", "load_pwhl_game_info")

    def __init__(self) -> None:
        from sportsdataverse.pwhl import pwhl_loaders

        self._loaders = {n: getattr(pwhl_loaders, n) for n in self.NAMES}
        self._memo: dict[tuple[str, int], pl.DataFrame] = {}

    def get(self, name: str, season: int) -> pl.DataFrame:
        if (name, season) not in self._memo:
            self._memo[(name, season)] = self._loaders[name](season)
        return self._memo[(name, season)]

    def forget(self, season: int) -> None:
        self._memo = {k: v for k, v in self._memo.items() if k[1] != season}

    def one(self, name: str) -> Callable[..., pl.DataFrame]:
        """A ``loader(season)`` drop-in over the memo."""
        return lambda season, *a, **kw: self.get(name, int(season))


@contextlib.contextmanager
def memoized_rating_loaders(inputs: SeasonInputs) -> Iterator[None]:
    """Route ``pwhl_ratings_from_proxy``'s in-body loader imports to the memo for the ``with`` block.

    Stopgap until sdv-py gives the ratings a preloaded-frame or per-date history entry point: one
    call per game date would otherwise re-download the season's pbp, schedule and game info.
    """
    from sportsdataverse.pwhl import pwhl_loaders

    saved = {n: getattr(pwhl_loaders, n) for n in ("load_pwhl_pbp", "load_pwhl_schedules", "load_pwhl_game_info")}
    for n in saved:
        setattr(pwhl_loaders, n, inputs.one(n))
    try:
        yield
    finally:
        for n, fn in saved.items():
            setattr(pwhl_loaders, n, fn)


# ----------------------------------------------------------------------------- builders


def _with_season(df: pl.DataFrame, season: int) -> pl.DataFrame:
    if "season" in df.columns:
        return df.with_columns(pl.col("season").cast(pl.Int64))
    return df.select(pl.lit(season, dtype=pl.Int64).alias("season"), pl.all())


def build_impact(season: int, inputs: SeasonInputs, tags: set[str], *, log=print) -> dict[str, pl.DataFrame]:
    from sportsdataverse.pwhl.pwhl_player_impact import pwhl_special_teams_value

    out = {}
    if "pwhl_special_teams_value" in tags:
        pbp, shifts = inputs.get("load_pwhl_pbp", season), inputs.get("load_pwhl_shifts", season)
        out["pwhl_special_teams_value"] = _with_season(pwhl_special_teams_value(pbp, shifts), season)
    return out


def season_games(schedule: pl.DataFrame, game_info: pl.DataFrame) -> pl.DataFrame:
    """Regular-season and playoff games in the ``pwhl_predict_games`` shape, dated by ``game_date_iso``.

    The schedule's own ``game_date`` has no year; the local date of ``game_info.game_date_iso`` is
    the date ``pwhl_ratings_from_proxy`` splits on.
    """
    dates = game_info.select(
        pl.col("game_id").cast(pl.Int64),
        pl.col("game_date_iso").str.slice(0, 10).str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias("game_date"),
    ).unique("game_id")
    games = schedule.filter(pl.col("game_type").is_in(["regular", "playoffs"])).select(
        pl.col("game_id").cast(pl.Int64),
        pl.col("home_team").cast(pl.String),
        pl.col("away_team").cast(pl.String),
        pl.lit(False).alias("neutral_site"),
    )
    assert games.schema["game_id"] == dates.schema["game_id"]
    return (
        games.join(dates, on="game_id", how="left")
        .drop_nulls(["game_id", "game_date", "home_team", "away_team"])
        .unique("game_id")
        .sort("game_date", "game_id")
    )


def build_pregame(season: int, inputs: SeasonInputs, tags: set[str], *, log=print) -> dict[str, pl.DataFrame]:
    from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games
    from sportsdataverse.pwhl.pwhl_team_ratings import pwhl_team_ratings

    games = season_games(inputs.get("load_pwhl_schedules", season), inputs.get("load_pwhl_game_info", season))
    ratings, preds = [], []
    started = time.monotonic()
    with memoized_rating_loaders(inputs):
        dates = games["game_date"].unique().sort().to_list()
        for i, d in enumerate(dates):
            snap = pwhl_team_ratings(season, as_of_date=d)
            if snap.is_empty():
                continue
            ratings.append(
                snap.select(pl.col("season").cast(pl.Int64), pl.lit(d).alias("as_of_date"), pl.exclude("season"))
            )
            day = games.filter(pl.col("game_date") == d)
            p = pwhl_predict_games(day.drop("game_date"), snap)
            if p.height:
                preds.append(p.join(day.select("game_id", "game_date"), on="game_id", how="left"))
            if i % 20 == 0:
                log(f"  {season} pregame: {i + 1}/{len(dates)} dates ({time.monotonic() - started:.0f}s)")
    out: dict[str, pl.DataFrame] = {}
    if "pwhl_team_ratings" in tags and ratings:
        out["pwhl_team_ratings"] = pl.concat(ratings).sort("as_of_date", "team")
    if "pwhl_game_predictions" in tags and preds:
        pred = pl.concat(preds, how="diagonal_relaxed")
        out["pwhl_game_predictions"] = pred.select(
            pl.lit(season, dtype=pl.Int64).alias("season"),
            "game_id",
            "game_date",
            pl.col("game_date").alias("as_of_date"),
            pl.exclude("game_id", "game_date"),
        ).sort("game_date", "game_id")
    return out


def build_upcoming(season: int, inputs: SeasonInputs, tags: set[str], *, log=print) -> dict[str, pl.DataFrame]:
    """The games still to be played. No games published yet this season (or no schedule) builds nothing."""
    from sportsdataverse.errors import NoDataError
    from sportsdataverse.pwhl.pwhl_market import pwhl_upcoming_predictions

    try:
        return {"pwhl_upcoming_predictions": pwhl_upcoming_predictions(season)}
    except NoDataError as exc:
        log(f"  {season} upcoming: nothing to build from yet ({exc})")
        return {}


BUILDERS = {"impact": build_impact, "pregame": build_pregame, "upcoming": build_upcoming}


# ----------------------------------------------------------------------------- write


def asset_path(out: Path, tag: str, season: int, fmt: str) -> Path:
    return out / tag / fmt / f"{tag}_{season}.{fmt}"


def write_tag_season(df: pl.DataFrame, out: Path, tag: str, season: int, *, stamped_at: datetime) -> list[Path]:
    """Write ``{tag}_{season}.{rds,csv,parquet}``; an empty frame writes nothing.

    An empty frame also removes the season's files from an earlier build, so a stale file can
    never be uploaded as this build's result. An ``upcoming`` table with its columns and no rows is
    written: it says that no game is left, where the file it replaces still lists some.
    """
    if df.height == 0 and not (BY_TAG[tag].family == "upcoming" and df.width):
        for fmt in FORMATS:
            asset_path(out, tag, season, fmt).unlink(missing_ok=True)
        return []
    paths = []
    for fmt in FORMATS:
        path = asset_path(out, tag, season, fmt)
        path.parent.mkdir(parents=True, exist_ok=True)
        if fmt == "parquet":
            df.write_parquet(path, compression="gzip")
        elif fmt == "csv":
            df.write_csv(path)
        else:
            write_rds(
                df, path, cls=RDS_CLASS, attributes={"fastRhockey_timestamp": stamped_at, "fastRhockey_type": tag}
            )
        paths.append(path)
    return paths


def build(seasons: list[int], tags: set[str], out: Path, *, inputs: SeasonInputs | None = None, log=print) -> dict:
    """Build *tags* for *seasons* into *out*; returns ``{tag: {season: rows | hold reason}}``."""
    inputs = inputs or SeasonInputs()
    stamped_at = datetime.now(timezone.utc)
    report: dict[str, dict[int, int | str]] = {t: {} for t in sorted(tags)}
    for season in seasons:
        for family in FAMILIES:
            todo = set()
            for t in (t for t in tags if BY_TAG[t].family == family):
                if reason := hold_reason(BY_TAG[t], season):
                    report[t][season] = reason
                else:
                    todo.add(t)
            if not todo:
                continue
            log(f"{season} {family}: {', '.join(sorted(todo))}")
            frames = BUILDERS[family](season, inputs, todo, log=log)
            for t in sorted(todo):
                df = frames.get(t, pl.DataFrame())
                write_tag_season(df, out, t, season, stamped_at=stamped_at)
                report[t][season] = df.height
                log(f"  {t}_{season}: {df.height} rows")
        inputs.forget(season)
    return report


# ----------------------------------------------------------------------------- upload


#: Waits (seconds) before each repeat of a ``gh release upload`` that GitHub answered with a 5xx.
_UPLOAD_RETRY_WAITS = (5, 20)


def _after_failed_upload(tag: str, repo: str, path: Path) -> str:
    """What a failed upload of *path* left on *tag*: ``landed``, ``cleared`` or nothing (``""``).

    GitHub can answer a 5xx for a file it did take; the asset's digest then is this file's. An upload
    dropped midway leaves an asset in state ``starter``, which is deleted here: it downloads as a 404,
    the release object (and so ``--clobber``) does not list it, and every later upload of that name
    fails. Only the assets listing shows it. Each release has one publisher at a time (the workflows'
    concurrency groups), so the unfinished asset is this upload's.
    """

    def api(*args: str) -> str:
        return subprocess.run(
            ["gh", "api", *args], check=True, capture_output=True, text=True, timeout=120
        ).stdout

    unfinished = []
    try:
        rid = api(f"repos/{repo}/releases/tags/{tag}", "--jq", ".id").strip()
        listing = api(
            "--paginate",
            f"repos/{repo}/releases/{rid}/assets?per_page=100",
            "--jq",
            r'.[] | "\(.id)\t\(.state)\t\(.digest)\t\(.name)"',
        )
        for asset_id, state, digest, name in (ln.split("\t") for ln in listing.splitlines()):
            if name != path.name:
                continue
            if state != "uploaded":
                unfinished.append(asset_id)
            elif digest.removeprefix("sha256:") == _sha256(path).removeprefix("sha256:"):
                return "landed"
        for asset_id in unfinished:
            api("-X", "DELETE", f"repos/{repo}/releases/assets/{asset_id}")
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        print(f"WARNING: could not check {path.name}: {exc.stderr or exc}", file=sys.stderr)
        return ""
    return "cleared" if unfinished else ""


def _gh(args: list[str]) -> str:
    """Single ``gh`` chokepoint -- tests monkeypatch this to stay offline.

    A failed ``release upload`` runs up to three times: ``--clobber`` deletes the old asset first, so
    a failure in between leaves the file missing for users (pwhl_game_predictions' package_function.json,
    2026-12-31). It is repeated after a 5xx, or once a half-uploaded copy is cleared; any other error,
    a spent request limit included, is final.
    """
    waits = _UPLOAD_RETRY_WAITS if args[:2] == ["release", "upload"] else ()
    for wait in (*waits, None):
        try:
            return subprocess.run(
                ["gh", *args], check=True, capture_output=True, text=True, timeout=GH_TIMEOUT_SECONDS
            ).stdout
        except subprocess.CalledProcessError as exc:
            print(f"gh {' '.join(args[:3])}: {exc.stderr}", file=sys.stderr)  # the traceback leaves it out
            code = re.search(r"HTTP (5\d\d|422)", exc.stderr or "")  # 422: the name is taken
            if wait is None or code is None:
                raise
            left = _after_failed_upload(args[2], args[args.index("--repo") + 1], Path(args[3]))
            if left == "landed":
                return ""
            if code[1] == "422" and left != "cleared":
                raise
            time.sleep(wait)
    raise AssertionError("unreachable: the last try returns or raises")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def release_digests(tag: str, repo: str) -> dict[str, str] | None:
    """``{asset: "sha256:<hex>"}`` in one API call; ``None`` when the release does not exist."""
    try:
        out = _gh(["api", f"repos/{repo}/releases/tags/{tag}", "--jq", r'.assets[] | "\(.name)\t\(.digest)"'])
    except subprocess.CalledProcessError as exc:
        if "HTTP 404" in (exc.stderr or ""):
            return None
        raise
    return dict(ln.split("\t", 1) for ln in (out or "").splitlines() if "\t" in ln)


def manifest_name(tag: str) -> str:
    return f"{tag}_manifest.json"


def _remote_manifest(tag: str, repo: str) -> dict:
    """The manifest on the release, ``{}`` when it has none yet. Any other failure raises: read as
    "none", it would drop the other seasons."""
    try:
        raw = _gh(["release", "download", tag, "--repo", repo, "--pattern", manifest_name(tag), "--output", "-"])
    except subprocess.CalledProcessError as exc:
        if "no assets" not in (exc.stderr or ""):
            raise
        return {}
    return json.loads(raw)


def _sdv_py_source() -> str:
    dist = importlib.metadata.distribution("sportsdataverse")
    vcs = json.loads(dist.read_text("direct_url.json") or "{}").get("vcs_info", {})
    return f"sportsdataverse/sportsdataverse-py@{vcs.get('commit_id') or dist.version}"


def _producer_source() -> str:
    sha = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    return f"sportsdataverse/fastRhockey-pwhl-data@{sha}"


def plan_upload(
    out: Path, tag: str, seasons: list[int], remote: dict[str, str], manifest: dict
) -> tuple[list[Path], list[int]]:
    """The changed season files (parquet last per season) and the seasons they cover; held ones refused.

    A season is unchanged when its parquet is the one on the release and in the release's *manifest*.
    """
    published = {
        name: f"sha256:{digest}"
        for entry in (manifest.get("seasons") or {}).values()
        for name, digest in entry["files"].items()
    }
    files, changed = [], []
    for season in seasons:
        if hold_reason(BY_TAG[tag], season):
            continue
        paths = [p for f in FORMATS if (p := asset_path(out, tag, season, f)).exists()]
        if not paths:
            continue
        pq = paths[-1] if paths[-1].suffix == ".parquet" else None
        done = pq is not None and _sha256(pq) == remote.get(pq.name) == published.get(pq.name)
        if done and all(p.name in remote for p in paths):
            continue  # the rds embeds a write time and never matches itself
        files += [p for p in paths if p is pq or remote.get(p.name) != _sha256(p)]
        changed.append(season)
    return files, changed


def write_manifest(out: Path, tag: str, seasons: list[int], previous: dict, *, source: str, producer: str) -> Path:
    """Merge *seasons*' files into the *previous* manifest and write it into ``out/tag``."""
    entries = {str(k): v for k, v in (previous.get("seasons") or {}).items()}
    for season in seasons:
        pq = asset_path(out, tag, season, "parquet")
        entries[str(season)] = {
            "rows": pl.scan_parquet(pq).select(pl.len()).collect().item(),
            "built_at": datetime.fromtimestamp(pq.stat().st_mtime, timezone.utc).isoformat(timespec="seconds"),
            "files": {
                p.name: _sha256(p).removeprefix("sha256:")
                for f in FORMATS
                if (p := asset_path(out, tag, season, f)).exists()
            },
        }
    a = BY_TAG[tag]
    manifest = {
        "tag": tag,
        "function": f"sportsdataverse.{a.function}",
        "grain": a.grain,
        "version": source.rsplit("@", 1)[-1][:12],
        "source": source,
        "producer": producer,
        "seasons": dict(sorted(entries.items())),
    }
    path = out / tag / manifest_name(tag)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path


def upload_tag(out: Path, tag: str, seasons: list[int], *, repo: str = REPO, dry_run: bool = False) -> list[str]:
    """Upload *tag*'s changed season files, stamp the sidecars, then its manifest LAST; check digests."""
    remote = release_digests(tag, repo)
    previous = _remote_manifest(tag, repo) if remote else {}
    files, changed = plan_upload(out, tag, seasons, remote or {}, previous)
    if not files:
        print(f"{tag}: nothing changed")
        return []
    todo = [*files, write_manifest(out, tag, changed, previous, source=_sdv_py_source(), producer=_producer_source())]
    if dry_run:
        state = "new release" if remote is None else "existing release"
        for p in todo:
            print(f"[dry-run] {p.name} -> {repo}@{tag} ({state})")
        return [p.name for p in todo]
    if remote is None:
        a = BY_TAG[tag]
        notes = f"{tag}: sportsdataverse-py `{a.function}()`, one row per {a.grain}. Built by fastRhockey-pwhl-data."
        _gh(["release", "create", tag, "--repo", repo, "--title", tag, "--notes", notes])
    for p in todo:
        if p is todo[-1]:  # the manifest marks the release as complete
            upload_release_sidecars(tag, runner=_gh, pkg_function=PKG_FUNCTION.get(tag, PRODUCER), repo=repo)
        _gh(["release", "upload", tag, str(p), "--repo", repo, "--clobber"])
    live = release_digests(tag, repo) or {}
    bad = {p.name: live.get(p.name) for p in todo if live.get(p.name) != _sha256(p)}
    if bad:
        raise RuntimeError(f"{tag}: release digests do not match what was uploaded: {bad}")
    print(f"{tag}: uploaded {len(todo)} assets (seasons {changed}); digests verified")
    return [p.name for p in todo]


# ----------------------------------------------------------------------------- cli


def parse_seasons(spec: str) -> list[int]:
    """``2025``, ``2024:2026`` (this repo's range syntax) or ``2024,2026``."""
    out: list[int] = []
    for part in spec.replace("-", ":").split(","):
        lo, _, hi = part.strip().partition(":")
        out += range(int(lo), int(hi or lo) + 1)
    return sorted(set(out))


def select_tags(only: str) -> set[str]:
    """``all``, a family, or a comma list of tags; blocked analytics are never selected."""
    tags: set[str] = set()
    for item in (i.strip() for i in only.split(",")):
        if item == "all":
            tags |= {a.tag for a in ANALYTICS if a.family in FAMILIES}
        elif item in FAMILIES:
            tags |= {a.tag for a in ANALYTICS if a.family == item}
        elif item in BY_TAG:
            tags.add(item)
        else:
            raise SystemExit(f"--only: {item!r} is not all, a family {FAMILIES} or a tag")
    for t in sorted(t for t in tags if BY_TAG[t].blocked):
        print(f"skip {t}: {BY_TAG[t].blocked}")
    return {t for t in tags if not BY_TAG[t].blocked}


def add_parser(sub) -> None:
    p = sub.add_parser("analytics", help="build + publish the sdv-py PWHL analytics, one release per analytic")
    p.add_argument("--seasons", help="2025, 2024:2026 or 2024,2026")
    p.add_argument("--only", default="all", help="all, impact, pregame, upcoming, or a comma list of tags")
    p.add_argument("--out", default=str(REPO_ROOT / "out" / "analytics"))
    p.add_argument("--no-build", action="store_true", help="upload what is already in --out")
    p.add_argument("--upload", action="store_true", help="upload changed assets, manifest last; verify digests")
    p.add_argument("--dry-run", action="store_true", help="with --upload: list what would upload, upload nothing")
    p.add_argument("--repo", default=REPO)
    p.add_argument("--list", action="store_true", help="print the analytics and their status, then exit")


def run(args) -> int:
    if args.list:
        for a in ANALYTICS:
            print(f"{a.tag:28} {a.family:10} {a.grain:32} {a.blocked or 'buildable'}")
        return 0
    if not args.seasons:
        raise SystemExit("analytics: --seasons is required")
    seasons, tags, out = parse_seasons(args.seasons), select_tags(args.only), Path(args.out)
    if not args.no_build:
        report = build(seasons, tags, out)
        print(json.dumps(report, indent=2, sort_keys=True))
        if not args.upload:
            for tag, by_season in report.items():
                if built := [
                    s
                    for s, rows in by_season.items()
                    if isinstance(rows, int) and asset_path(out, tag, s, "parquet").exists()
                ]:
                    write_manifest(out, tag, built, {}, source=_sdv_py_source(), producer=_producer_source())
    if args.upload:
        for tag in sorted(tags):
            upload_tag(out, tag, seasons, repo=args.repo, dry_run=args.dry_run)
    return 0
