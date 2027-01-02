"""Dataset registry — Python port of ``pwhl_data_creation.R``'s ``DATASETS`` tribble.

Each entry maps a per-game ``final.json`` block to a season-level dataset and its
``sportsdataverse-data`` release tag. ``player_box`` is *derived* (skater_box +
goalie_box, tagged with ``player_type``), not a direct block.

Season is the **end year** everywhere (2026 == the 2025-26 season), matching
``fastRhockey::most_recent_pwhl_season()``.
"""

from __future__ import annotations

# (key, json_field, file_prefix, release_tag, description)
#
# ``description`` is not decoration: it is stamped onto each released rds as the
# ``fastRhockey_type`` attribute, which is what ``print.fastRhockey_data`` shows
# as the header. Keep the strings identical to the R tribble's ~description column.
DATASETS: list[tuple[str, str, str, str, str]] = [
    ("pbp", "pbp", "play_by_play", "pwhl_pbp", "PWHL play-by-play data"),
    (
        "shifts",
        "shifts",
        "shifts",
        "pwhl_shifts",
        "PWHL per-game player shifts (on-ice stints)",
    ),
    (
        "skater_box",
        "skaters",
        "skater_box",
        "pwhl_skater_boxscores",
        "PWHL skater boxscores",
    ),
    (
        "goalie_box",
        "goalies",
        "goalie_box",
        "pwhl_goalie_boxscores",
        "PWHL goalie boxscores",
    ),
    ("team_box", "team_box", "team_box", "pwhl_team_boxscores", "PWHL team boxscores"),
    ("game_info", "game_info", "game_info", "pwhl_game_info", "PWHL game info"),
    (
        "game_rosters",
        "game_rosters",
        "game_rosters",
        "pwhl_game_rosters",
        "PWHL per-game rosters",
    ),
    (
        "scoring_summary",
        "scoring_summary",
        "scoring_summary",
        "pwhl_scoring_summary",
        "PWHL scoring summary",
    ),
    (
        "penalty_summary",
        "penalty_summary",
        "penalty_summary",
        "pwhl_penalty_summary",
        "PWHL penalty summary",
    ),
    (
        "three_stars",
        "three_stars",
        "three_stars",
        "pwhl_three_stars",
        "PWHL three stars",
    ),
    (
        "officials",
        "officials",
        "officials",
        "pwhl_officials",
        "PWHL on-ice officials",
    ),
    (
        "shots_by_period",
        "shots_by_period",
        "shots_by_period",
        "pwhl_shots_by_period",
        "PWHL shots by period",
    ),
    (
        "shootout",
        "shootout_summary",
        "shootout_summary",
        "pwhl_shootout",
        "PWHL shootout summary",
    ),
]

# Derived: bind of skater_box + goalie_box with a player_type column.
PLAYER_BOX: tuple[str, str, str] = ("player_box", "player_box", "pwhl_player_boxscores")
PLAYER_BOX_DESC = "PWHL player boxscores"

# Every key that gets compiled + published (direct blocks + the derived one).
ALL_KEYS: list[str] = [key for key, *_ in DATASETS] + [PLAYER_BOX[0]]

# Season-level datasets derived after the compile, not from a final.json block
# (R's STEP 4 + STEP 5): (key, file_prefix, release_tag, description).
#   rosters   -- the season's distinct game_rosters rows, minus game_id/starting/status
#   schedules -- the raw schedule plus one availability flag per dataset
#   transactions, injured_reserve -- the league site's pages, not games (roster_moves.py)
DERIVED: list[tuple[str, str, str, str]] = [
    ("rosters", "rosters", "pwhl_rosters", "PWHL rosters"),
    ("schedules", "pwhl_schedule", "pwhl_schedules", "PWHL schedule"),
    ("transactions", "transactions", "pwhl_transactions", "PWHL transactions"),
    ("injured_reserve", "injured_reserve", "pwhl_injured_reserve", "PWHL injured reserve"),
]
DERIVED_KEYS: list[str] = [key for key, *_ in DERIVED]

#: Cross-season files the schedules stage also writes to the pwhl_schedules tag.
SCHEDULE_MASTER_STEMS: tuple[str, str] = ("pwhl_schedule_master", "pwhl_games_in_data_repo")
#: Their rds type stamps, as R labeled them.
SCHEDULE_MASTER_TYPES: dict[str, str] = {
    "pwhl_schedule_master": "PWHL schedules",
    "pwhl_games_in_data_repo": "PWHL games available in fastRhockey data repo",
}

# key -> (file_prefix, release_tag), including the derived datasets.
OUTPUTS: dict[str, tuple[str, str]] = (
    {key: (prefix, tag) for key, _field, prefix, tag, _desc in DATASETS}
    | {PLAYER_BOX[0]: (PLAYER_BOX[1], PLAYER_BOX[2])}
    | {key: (prefix, tag) for key, prefix, tag, _desc in DERIVED}
)

# key -> fastRhockey_type stamped on the rds.
TYPES: dict[str, str] = (
    {key: desc for key, _f, _p, _t, desc in DATASETS}
    | {PLAYER_BOX[0]: PLAYER_BOX_DESC}
    | {key: desc for key, _p, _t, desc in DERIVED}
)
