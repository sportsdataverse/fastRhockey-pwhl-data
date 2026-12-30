"""In-game win probability columns for ``pwhl_pbp``, as fastRhockey-nhl-data adds them to the NHL plays.

``sportsdataverse.pwhl.pwhl_in_game_win_prob`` replays each play's score, skaters and goalies and scores them with the
in-game model bundled in sportsdataverse-py. The pregame anchor is the league's home-ice prior, ``win_prob_from_margin(hfa)``,
as for the NHL: every game starts at the same number, so the columns do not depend on a rating.

Two columns follow the existing ones; rows, order and every other column stay as they are:

* ``home_win_prob``: the home team's win probability after the play. A shootout row scores as tied overtime, so the last
  row of a shootout game is not 1 or 0;
* ``away_win_prob``: ``1 - home_win_prob``.

A play whose state is unknown (no clock, or one that isn't ``mm:ss``) has null in both.

On since 2026-12-30, when all four seasons were published with them. ``PWHL_PBP_IN_GAME_WP=0`` leaves them out. The nightly
build writes only the current season. To drop the columns for good, change the default in :func:`in_game_wp_enabled`, then
rebuild every season (``daily_pwhl_python.yml`` with ``families: pbp``); the workflow has no switch for one run.
"""

from __future__ import annotations

import os

import polars as pl

WP_COLUMNS = ("home_win_prob", "away_win_prob")


def in_game_wp_enabled() -> bool:
    """Whether this build adds the two columns (all but ``PWHL_PBP_IN_GAME_WP=0``)."""
    return os.environ.get("PWHL_PBP_IN_GAME_WP", "1") != "0"


def pregame_prior() -> float:
    """The home win probability of the PWHL's home-ice margin, before anything is known about the teams."""
    from sportsdataverse.nhl.nhl_market import win_prob_from_margin
    from sportsdataverse.nhl.nhl_prediction_constants import get_constants

    return win_prob_from_margin(get_constants("pwhl").hfa, league="pwhl")


def add_in_game_wp(pbp: pl.DataFrame) -> pl.DataFrame:
    """*pbp*, a season of whole games in feed order, with :data:`WP_COLUMNS` appended (replaced if already there)."""
    from sportsdataverse.pwhl import pwhl_in_game_win_prob

    base = pbp.drop(WP_COLUMNS, strict=False)
    if base.height == 0:
        return base.with_columns(pl.lit(None, dtype=pl.Float64).alias(c) for c in WP_COLUMNS)
    clock = pl.col("time_of_period")  # an unreadable clock would stop the whole build in the scorer
    known = base.with_columns(pl.when(clock.str.contains(r"^\d+:\d{2}$")).then(clock).alias("time_of_period"))
    wp = pwhl_in_game_win_prob(known, pregame_prior())["home_win_prob"]
    if wp.len() != base.height:
        raise RuntimeError(f"pwhl_in_game_win_prob returned {wp.len()} rows for {base.height} plays")
    home = wp.fill_nan(None)
    return base.with_columns(home.alias("home_win_prob"), (1.0 - home).alias("away_win_prob"))
