"""Season driver — enumerate a season's games, compile, write the release formats.

Mirrors ``pwhl_data_creation.R``: read the season schedule to get its game ids,
stream each ``pwhl/json/final/{game_id}.json``, compile, then write
parquet + rds + csv per dataset.

``raw_root`` is either a local ``fastRhockey-pwhl-raw`` checkout or the
``raw.githubusercontent.com`` base URL (R's ``RAW_BASE``).

Season is the **end year** (2026 == 2025-26).
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import polars as pl

from pwhl_data_build import roster_moves
from pwhl_data_build.build import build_season
from pwhl_data_build.config import OUTPUTS, SCHEDULE_MASTER_STEMS, SCHEDULE_MASTER_TYPES, TYPES
from pwhl_data_build.in_game_wp import add_in_game_wp, in_game_wp_enabled
from pwhl_data_build.io import cast_ids_int64, write_dataset

log = logging.getLogger(__name__)

RAW_BASE = "https://raw.githubusercontent.com/sportsdataverse/fastRhockey-pwhl-raw/main"


def _is_url(root: str | Path) -> bool:
    return str(root).startswith(("http://", "https://"))


def _read_bytes(root: str | Path, rel: str) -> bytes | None:
    """Fetch ``rel`` under ``root`` from disk or over HTTP; None when missing."""
    if _is_url(root):
        try:
            with urllib.request.urlopen(f"{str(root).rstrip('/')}/{rel}", timeout=60) as r:
                return r.read()
        except Exception:
            return None
    p = Path(root) / rel
    return p.read_bytes() if p.exists() else None


def read_r_parquet(raw: bytes) -> pl.DataFrame:
    """An R/arrow-written parquet as a plain polars frame.

    Read via pyarrow: the file carries key-value metadata that is not valid UTF-8,
    which polars rejects outright. Field metadata is dropped too, so an R vctrs
    extension column (``glue`` strings) loads as its storage type.
    """
    import io as _io

    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(_io.BytesIO(raw))
    plain = pa.schema([pa.field(f.name, f.type) for f in table.schema])
    return pl.from_arrow(table.cast(plain))


def season_schedule(season_year: int, raw_root: str | Path) -> pl.DataFrame | None:
    """The raw schedule for ``season_year``; None when the file is missing."""
    rel = f"pwhl/schedules/parquet/pwhl_schedule_{season_year}.parquet"
    raw = _read_bytes(raw_root, rel)
    return None if raw is None else read_r_parquet(raw)


# Schedule availability flags, in R's STEP 5 order: flag column -> dataset key.
SCHEDULE_FLAGS: dict[str, str] = {
    "PBP": "pbp",
    "player_box": "player_box",
    "skater_box": "skater_box",
    "goalie_box": "goalie_box",
    "team_box": "team_box",
    "game_info": "game_info",
    "game_rosters": "game_rosters",
    "scoring_summary": "scoring_summary",
    "penalty_summary": "penalty_summary",
    "three_stars": "three_stars",
    "officials": "officials",
    "shots_by_period": "shots_by_period",
    "shootout": "shootout",
}


def derive_rosters(season: dict[str, pl.DataFrame], season_year: int) -> pl.DataFrame | None:
    """R STEP 4: the season's distinct game_rosters rows, minus the per-game columns."""
    gr = season.get("game_rosters")
    if gr is None or gr.height == 0:
        return None
    drop = [c for c in ("game_id", "starting", "status") if c in gr.columns]
    return gr.drop(drop).unique(maintain_order=True).with_columns(season=pl.lit(season_year, dtype=pl.Int32))


def derive_schedule(sched: pl.DataFrame, season: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """R STEP 5: the raw schedule plus one boolean per dataset (game has rows in it)."""
    gid = pl.col("game_id").cast(pl.Int64, strict=False)

    def ids(key: str) -> list[int]:
        df = season.get(key)
        if df is None or "game_id" not in df.columns:
            return []
        return df["game_id"].cast(pl.Int64, strict=False).drop_nulls().unique().to_list()

    flags = [gid.is_in(ids(key)).alias(col) for col, key in SCHEDULE_FLAGS.items()]
    return sched.with_columns(flags).unique(maintain_order=True).sort("game_date", descending=True, nulls_last=True, maintain_order=True)


RELEASE_BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
FIRST_SEASON = 2024  # the PWHL's first season (2023-24)


def schedule_master(
    out_dir: str | Path, season_year: int, current: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame] | None:
    """R's cross-season master: every season's schedule, sorted by game_date descending.

    Like R's ``list.files("pwhl/schedules/rds")``, it binds EVERY season file in the
    output tree, later seasons included, so rebuilding an old season keeps the newer
    ones; ``current`` replaces its own season. A season from FIRST_SEASON through the
    newest one that is not on disk comes from the published release, and so does
    any later season the release has (a fresh output dir rebuilding an old season).
    ``game_date`` is text such as "Wed, Nov 26", so the sort, like R's arrange(),
    is not chronological. If a season up to the newest known one can't be found,
    returns None so the caller writes no master rather than publish a truncated one
    over a complete one. Returns ``(master, games_in_data_repo)``.
    """
    pq_dir = Path(out_dir) / "schedules" / "parquet"
    local = {
        int(m.group(1)): f
        for f in (pq_dir.glob("pwhl_schedule_*.parquet") if pq_dir.is_dir() else [])
        if (m := re.fullmatch(r"pwhl_schedule_(\d{4})\.parquet", f.name))
    }
    frames = [current]
    top = max([season_year, *local])
    yr = FIRST_SEASON
    while True:
        if yr != season_year:
            stem = f"pwhl_schedule_{yr}.parquet"
            raw = local[yr].read_bytes() if yr in local else _read_bytes(f"{RELEASE_BASE}/pwhl_schedules", stem)
            if raw is None:
                if yr <= top:  # a gap below the newest known season: never publish a master with a hole
                    log.error("schedule master: %s is neither on disk nor on the release; master not written", stem)
                    return None
                break  # past the newest season the release has
            frames.append(read_r_parquet(raw))
        elif yr > top:
            break
        yr += 1
    # ids are String in the R-era files and Int64 in ours: unify before the bind
    master = (
        pl.concat([cast_ids_int64(f) for f in frames], how="diagonal_relaxed")
        .unique(subset=["game_id"], keep="first", maintain_order=True)
        .sort("game_date", descending=True, nulls_last=True, maintain_order=True)
    )
    return master, master.filter(pl.col("PBP") == True)  # noqa: E712 -- null drops out, as R's PBP == TRUE


def iter_final(raw_root: str | Path, game_ids: list[str]) -> Iterator[dict]:
    """Yield each game's parsed ``final.json`` (skipping any that are missing)."""
    for gid in game_ids:
        raw = _read_bytes(raw_root, f"pwhl/json/final/{gid}.json")
        if raw is None:
            continue
        try:
            yield json.loads(raw)
        except json.JSONDecodeError:
            log.warning("game %s: unparseable final.json, skipping", gid)


def write_datasets(season: dict[str, pl.DataFrame], out_dir: str | Path, season_year: int) -> dict[str, int]:
    """Write parquet + rds + csv for every compiled dataset; return row counts."""
    out = Path(out_dir)
    written: dict[str, int] = {}
    for key, df in season.items():
        prefix, _tag = OUTPUTS[key]
        write_dataset(df, out, key, prefix, season_year)
        written[key] = df.height
    return written


def compile_season(season_year: int, raw_root: str | Path) -> dict[str, pl.DataFrame]:
    """Enumerate + compile one season's datasets."""
    sched = season_schedule(season_year, raw_root)
    gids = [] if sched is None or "game_id" not in sched.columns else [
        str(g) for g in sched["game_id"].to_list() if g is not None
    ]
    log.info("season %s: %d games in schedule", season_year, len(gids))
    season = build_season(iter_final(raw_root, gids))
    rosters = derive_rosters(season, season_year)
    if rosters is not None:
        season["rosters"] = rosters
    if sched is not None and sched.height:
        season["schedules"] = derive_schedule(sched, season)
    return season


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Compile PWHL season datasets from raw JSON.")
    ap.add_argument(
        "-s",
        "--season",
        type=int,
        required=True,
        help="season END year (2026 = 2025-26)",
    )
    ap.add_argument("--raw-root", default=RAW_BASE, help="pwhl-raw checkout path or base URL")
    ap.add_argument("--out", default="pwhl", help="output dir (default: pwhl)")
    ap.add_argument(
        "--families", nargs="+", default=None, metavar="KEY", help="restrict to these dataset families (default: all)"
    )
    args = ap.parse_args(argv)
    if args.families:
        unknown = sorted(set(args.families) - set(TYPES))
        if unknown:
            ap.error(f"unknown families: {unknown} (known: {sorted(TYPES)})")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    wanted = set(args.families or TYPES)
    moves = wanted & set(roster_moves.MOVES)
    season = compile_season(args.season, args.raw_root) if wanted - moves else {}
    season = {k: v for k, v in season.items() if k in wanted}
    if "pbp" in season and in_game_wp_enabled():
        season["pbp"] = add_in_game_wp(season["pbp"])
    written = write_datasets(season, args.out, args.season)
    if "schedules" in season:
        built = schedule_master(args.out, args.season, season["schedules"])
        for stem, df in zip(SCHEDULE_MASTER_STEMS, built or ()):
            write_dataset(df, Path(args.out), "schedules", "", args.season, data_type=SCHEDULE_MASTER_TYPES[stem], stem=stem)
            written[stem] = df.height
    if moves:  # last: they name players from the rosters in the output tree
        built = roster_moves.build(
            args.season, lambda rel: _read_bytes(args.raw_root, rel), roster_moves.all_rosters(args.out)
        )
        written |= write_datasets({k: v for k, v in built.items() if k in moves}, args.out, args.season)
    for key, n in sorted(written.items()):
        log.info("%s: %d rows", key, n)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
