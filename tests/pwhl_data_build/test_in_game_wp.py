"""The win probability columns of ``pwhl_pbp``, on two real games.

``fixtures/pbp_2027_two_games.parquet`` has every play of games 365 (decided in regulation) and 374 (Ottawa beat
Hamilton in a shootout), as published in ``play_by_play_2027.parquet`` on 2026-12-30.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from pwhl_data_build import season as season_module
from pwhl_data_build.in_game_wp import WP_COLUMNS, add_in_game_wp, pregame_prior

FIX = Path(__file__).parents[1] / "fixtures" / "pbp_2027_two_games.parquet"
REGULATION, SHOOTOUT = 365, 374


@pytest.fixture
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX)


def test_two_columns_follow_and_nothing_else_changes(pbp: pl.DataFrame) -> None:
    out = add_in_game_wp(pbp)
    assert out.columns == [*pbp.columns, *WP_COLUMNS] and out.select(pbp.columns).equals(pbp)
    home, away = out["home_win_prob"], out["away_win_prob"]
    assert home.dtype == away.dtype == pl.Float64 and home.null_count() == 0
    assert home.is_between(0, 1).all() and (home + away - 1).abs().max() < 1e-12
    assert add_in_game_wp(out).equals(out)  # a second pass replaces them


def test_a_game_starts_at_the_prior_and_ends_on_the_winner(pbp: pl.DataFrame) -> None:
    out = add_in_game_wp(pbp)
    starts = out.group_by("game_id", maintain_order=True).first()["home_win_prob"]
    assert starts.n_unique() == 1 and starts[0] == pytest.approx(pregame_prior(), abs=0.02)  # no rating in it
    assert pregame_prior() == pytest.approx(0.5502, abs=5e-4)  # the PWHL's home ice, not the NHL's
    game = out.filter(pl.col("game_id") == REGULATION)
    goals = game.filter(pl.col("event") == "goal")
    home_won = (goals["team_id"] == goals["home_team_id"]).sum() * 2 > goals.height
    assert (game["home_win_prob"][-1] > 0.95) if home_won else (game["home_win_prob"][-1] < 0.05)
    # nothing decides a shootout here: its rows stand at a tied overtime
    attempts = out.filter(pl.col("game_id") == SHOOTOUT, pl.col("event") == "shootout")["home_win_prob"]
    assert attempts.len() == 12 and attempts.n_unique() == 1 and 0.4 < attempts[0] < 0.6


@pytest.mark.parametrize("clock", [None, "", "12", "1:2:3"])
def test_a_play_without_a_readable_clock_is_null_and_alone(pbp: pl.DataFrame, clock: str | None) -> None:
    row = 40
    broken = pbp.with_row_index("_i").with_columns(
        time_of_period=pl.when(pl.col("_i") == row).then(pl.lit(clock, pl.String)).otherwise("time_of_period")
    ).drop("_i")
    out = add_in_game_wp(broken)
    assert out["time_of_period"][row] == clock  # the published column is left as it came
    for c in WP_COLUMNS:
        assert out[c].is_null().arg_true().to_list() == [row]


def test_the_build_adds_the_columns_unless_told_not_to(pbp: pl.DataFrame, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(season_module, "compile_season", lambda *a: {"pbp": pbp})
    for switch, columns in ((None, list(WP_COLUMNS)), ("0", []), ("1", list(WP_COLUMNS))):
        if switch is None:
            monkeypatch.delenv("PWHL_PBP_IN_GAME_WP", raising=False)
        else:
            monkeypatch.setenv("PWHL_PBP_IN_GAME_WP", switch)
        assert season_module.main(["-s", "2027", "--families", "pbp", "--out", str(tmp_path)]) == 0
        written = pl.read_parquet(tmp_path / "pbp" / "parquet" / "play_by_play_2027.parquet")
        assert written.columns == [*pbp.columns, *columns] and written.height == pbp.height


def test_a_season_without_plays_keeps_the_columns_typed(pbp: pl.DataFrame) -> None:
    assert add_in_game_wp(pbp.clear()).schema["home_win_prob"] == pl.Float64
