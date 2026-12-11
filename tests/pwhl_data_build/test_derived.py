"""Derived season datasets: rosters + schedules (R STEP 4/5) and the schedule master."""

from __future__ import annotations

import io
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from pwhl_data_build import season as S
from pwhl_data_build.config import SCHEDULE_MASTER_STEMS
from pwhl_data_build.publish import publish_season


def _sched(ids: list[str], dates: list[str], season: int) -> pl.DataFrame:
    return pl.DataFrame(
        {"game_id": ids, "season": [season] * len(ids), "game_date": dates, "home_team_id": ["1"] * len(ids)},
        schema_overrides={"season": pl.Int32},
    )


def test_rosters_drop_per_game_columns_dedupe_and_stamp_season() -> None:
    gr = pl.DataFrame(
        {
            "game_id": [1, 2, 2],
            "player_id": [7, 7, 8],
            "starting": [1, 0, 1],
            "status": ["a", "b", "a"],
            "team_id": [1, 1, 1],
        }
    )
    out = S.derive_rosters({"game_rosters": gr}, 2027)
    assert out.columns == ["player_id", "team_id", "season"]
    assert out.height == 2  # player 7 appears in two games but is one roster row
    assert out.schema["season"] == pl.Int32 and out["season"].unique().to_list() == [2027]
    assert S.derive_rosters({}, 2027) is None


def test_schedule_flags_mark_games_with_rows_and_sort_newest_first() -> None:
    sched = _sched(["10", "11", "12"], ["2026-11-21", "2026-11-28", "2026-11-22"], 2027)
    season = {"pbp": pl.DataFrame({"game_id": [10, 11]}), "shootout": pl.DataFrame({"game_id": ["11"]})}
    out = S.derive_schedule(sched, season)
    assert out["game_id"].to_list() == ["11", "12", "10"]
    assert out["PBP"].to_list() == [True, False, True]
    assert out["shootout"].to_list() == [True, False, False]  # a string id still matches
    assert out["officials"].to_list() == [False] * 3  # absent dataset -> all False
    assert list(S.SCHEDULE_FLAGS) == out.columns[-len(S.SCHEDULE_FLAGS) :]


def test_read_r_parquet_drops_r_extension_metadata() -> None:
    field = pa.field("game_json_url", pa.string(), metadata={b"ARROW:extension:name": b"arrow.r.vctrs"})
    buf = io.BytesIO()
    pq.write_table(pa.table({"game_json_url": pa.array(["u"])}, schema=pa.schema([field])), buf)
    df = S.read_r_parquet(buf.getvalue())
    assert df.schema["game_json_url"] == pl.String


def test_schedule_master_binds_prior_seasons_with_one_id_dtype(tmp_path: Path, monkeypatch) -> None:
    flags = {c: [True] for c in S.SCHEDULE_FLAGS}
    # 2025 built in this run (Int64 ids), 2024 only on the "release" (R-era String ids)
    local = tmp_path / "schedules" / "parquet"
    local.mkdir(parents=True)
    pl.DataFrame({"game_id": [5], "season": [2025], "game_date": ["2025-01-02"], **flags}).write_parquet(
        local / "pwhl_schedule_2025.parquet"
    )
    r_era = _sched(["1"], ["2024-01-01"], 2024).with_columns(**{c: pl.lit(c != "PBP") for c in S.SCHEDULE_FLAGS})
    buf = io.BytesIO()
    pq.write_table(r_era.to_arrow(), buf)
    monkeypatch.setattr(
        S, "_read_bytes", lambda root, rel: buf.getvalue() if rel == "pwhl_schedule_2024.parquet" else None
    )

    current = _sched(["9"], ["2026-12-01"], 2026).with_columns(**{c: pl.lit(True) for c in S.SCHEDULE_FLAGS})
    master, in_repo = S.schedule_master(tmp_path, 2026, S.cast_ids_int64(current))
    assert master["game_id"].to_list() == [9, 5, 1]  # newest first, every season
    assert master.schema["game_id"] == pl.Int64
    assert in_repo["game_id"].to_list() == [9, 5]  # 2024's game has no PBP


def test_publish_ships_the_schedule_master_with_the_season(tmp_path: Path) -> None:
    for stem in ("pwhl_schedule_2027", *SCHEDULE_MASTER_STEMS):
        d = tmp_path / "schedules" / "parquet"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{stem}.parquet").write_bytes(b"x")
    done = publish_season(tmp_path, 2027, dry_run=True)
    assert sorted(n for _t, n in done) == sorted(f"{s}.parquet" for s in ("pwhl_schedule_2027", *SCHEDULE_MASTER_STEMS))
    assert {t for t, _n in done} == {"pwhl_schedules"}


def _write_season(d: Path, yr: int, gid: int) -> None:
    flags = {c: [True] for c in S.SCHEDULE_FLAGS}
    pl.DataFrame({"game_id": [gid], "season": [yr], "game_date": [f"{yr}-01-01"], **flags}).write_parquet(
        d / f"pwhl_schedule_{yr}.parquet"
    )


def test_rebuilding_an_old_season_keeps_the_later_ones(tmp_path: Path, monkeypatch) -> None:
    """R binds every season file on disk; binding only up to the built season truncated the master."""
    d = tmp_path / "schedules" / "parquet"
    d.mkdir(parents=True)
    for yr, gid in ((2024, 1), (2025, 5), (2026, 9)):
        _write_season(d, yr, gid)
    (d / "pwhl_schedule_master.parquet").write_bytes(b"not a season file")  # must not be globbed
    monkeypatch.setattr(S, "_read_bytes", lambda root, rel: None)
    current = pl.read_parquet(d / "pwhl_schedule_2025.parquet").with_columns(game_id=pl.lit(6, dtype=pl.Int64))
    master, _ = S.schedule_master(tmp_path, 2025, current)
    assert master["season"].unique().sort().to_list() == [2024, 2025, 2026]
    assert 6 in master["game_id"].to_list() and 5 not in master["game_id"].to_list()  # current replaces its season


def test_a_missing_season_writes_no_master(tmp_path: Path, monkeypatch) -> None:
    d = tmp_path / "schedules" / "parquet"
    d.mkdir(parents=True)
    _write_season(d, 2026, 9)  # 2024 and 2025 neither on disk nor on the release
    monkeypatch.setattr(S, "_read_bytes", lambda root, rel: None)
    assert S.schedule_master(tmp_path, 2027, pl.read_parquet(d / "pwhl_schedule_2026.parquet")) is None


def test_a_fresh_out_dir_still_binds_later_seasons_from_the_release(tmp_path: Path, monkeypatch) -> None:
    """Rebuilding 2025 into an empty dir must still pull 2026 (and stop at the first season the release lacks)."""
    rel = tmp_path / "rel"
    rel.mkdir()
    for yr, gid in ((2024, 1), (2026, 9)):
        _write_season(rel, yr, gid)
    asked: list[str] = []

    def fake(root, name):
        asked.append(name)
        f = rel / name
        return f.read_bytes() if f.exists() else None

    monkeypatch.setattr(S, "_read_bytes", fake)
    out = tmp_path / "out"
    current = pl.DataFrame(
        {"game_id": [5], "season": [2025], "game_date": ["2025-01-01"], **{c: [True] for c in S.SCHEDULE_FLAGS}}
    )
    master, _ = S.schedule_master(out, 2025, current)
    assert sorted(master["season"].unique().to_list()) == [2024, 2025, 2026]
    assert asked[-1] == "pwhl_schedule_2027.parquet"  # probed one past the newest, then stopped
