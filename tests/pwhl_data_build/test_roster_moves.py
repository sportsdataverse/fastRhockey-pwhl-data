"""Transactions and injured-reserve stints, on sentences and table rows copied from thepwhl.com."""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest
from pwhl_data_build import roster_moves as rm

ROSTER = [
    (2026, 251, "Dayle", "Ross", 4, "New York Sirens", "NY"),
    (2026, 195, "Dominique", "Petrie", 2, "Minnesota Frost", "MIN"),
    (2026, 31, "Marie-Philip", "Poulin", 3, "Montréal Victoire", "MTL"),
    (2026, 98, "Maureen", "Murphy", 3, "Montréal Victoire", "MTL"),
    (2026, 59, "Emerance", "Maschmeyer", 9, "Vancouver Goldeneyes", "VAN"),
    (2026, 75, "Sarah", "Nurse", 9, "Vancouver Goldeneyes", "VAN"),
    (2026, 208, "Megan", "Carter", 8, "Seattle Torrent", "SEA"),
    (2026, 191, "Katy", "Knoll", 2, "Minnesota Frost", "MIN"),
    (2026, 21, "Taylor", "Fox", 2, "Minnesota Frost", "MIN"),
]
SIGNINGS = {
    "section": "", "heading": "Signings", "columns": ["Date", "Player", "Position", "Team", "Contract Type"],
    "rows": [
        ["Jun 3, 2026", "Taylor Heise", "F", "Minnesota Frost", "One-Year Standard Player Agreement"],
        ["Dec 1, 2025", "Erica Rieder", "D", "PWHL Seattle", "10-Day Contract"],
    ],
    "links": [["/en/stats/player/21/9/taylor-heise", "/en/news/2026/june/03/x"], []],
}  # fmt: skip
TRADES = {
    "section": "", "heading": "Trades", "columns": ["Team 1", "Receives", "Team 2", "Receives", "Date"],
    "rows": [["Seattle Torrent", "D Megan Carter\n2026 third-round pick", "Minnesota Frost", "F Katy Knoll", "Jan 5, 2026"]],
    "links": [["/en/news/2026/january/05/trade"]],
}  # fmt: skip


@pytest.fixture
def rosters() -> pl.DataFrame:
    cols = ["season", "player_id", "first_name", "last_name", "team_id", "team", "team_abbr"]
    return pl.DataFrame(ROSTER, schema=cols, orient="row")


def _post(day: str, *sentences: str, title: str = "") -> dict:
    return {"url": f"u/{day}", "date": day, "title": title, "sentences": list(sentences)}


def _build(rosters: pl.DataFrame, *posts: dict, **missing) -> dict[str, pl.DataFrame]:
    def read(rel: str) -> bytes | None:
        name = rel.rsplit("/", 1)[-1]
        if name in missing.get("missing", ()):
            return None
        if name.startswith("news"):
            return json.dumps(list(posts)).encode()
        return json.dumps({"tables": [SIGNINGS, TRADES] if "2026" in name else []}).encode()

    return rm.build(2026, read, rosters)


def _stints(rosters: pl.DataFrame, *posts: dict) -> list[tuple]:
    df = _build(rosters, *posts).get("injured_reserve")
    cols = ["player", "placed_date", "retroactive_to", "activated_date", "injury"]
    return [] if df is None else df.select(cols).rows()


def test_placed_backdated_then_activated(rosters) -> None:
    placed = _post(
        "2026-01-08",
        "The roster move corresponds with forward Dominique Petrie being placed on long-term injured reserve (LTIR), "
        "retroactive to Jan. 5 after sustaining a lower-body injury in Sunday’s game against Montréal.",
        title="FROST SIGN FORWARD KAITLYN O’DONOHOE, PLACE DOMINIQUE PETRIE ON LTIR",
    )
    back = _post("2026-02-01", "Petrie has been activated from LTIR.", title="FROST ACTIVATE DOMINIQUE PETRIE FROM LTIR")
    expect = ("Dominique Petrie", date(2026, 1, 8), date(2026, 1, 5), date(2026, 2, 1), "lower-body injury")
    assert _stints(rosters, placed, back) == [expect]


@pytest.mark.parametrize(
    "sentence",
    [
        "Sirens rookie Dayle Ross, who has played two games after beginning the season on LTIR, is the team’s youngest.",
        "Dayle Ross returned after a stint on LTIR last season.",
        "The Sirens have a player on LTIR and Dayle Ross in the lineup.",
    ],
)
def test_a_look_back_opens_no_stint(rosters, sentence) -> None:
    assert _stints(rosters, _post("2026-01-18", sentence)) == []


def test_a_mark_in_brackets_is_about_the_last_name_only(rosters) -> None:
    said = "Goaltender Emerance Maschmeyer (backup tonight) and forward Sarah Nurse (on LTIR) were also named to the team."
    assert [s[0] for s in _stints(rosters, _post("2026-01-09", said))] == ["Sarah Nurse"]


def test_two_players_back_in_one_sentence_but_not_her_college_teammate(rosters) -> None:
    both = "Marie-Philip Poulin and Maureen Murphy both return to action tonight after missing 10 and nine games on LTIR."
    one = "Megan Carter, who won three Beanpot titles alongside Knoll, was activated from LTIR and made her season debut."
    got = _stints(rosters, _post("2026-04-25", both), _post("2026-01-25", one))
    assert {(s[0], s[3]) for s in got} == {
        ("Marie-Philip Poulin", date(2026, 4, 25)), ("Maureen Murphy", date(2026, 4, 25)), ("Megan Carter", date(2026, 1, 25)),
    }  # fmt: skip


def test_a_season_summary_is_read_by_its_own_dates_and_old_names(rosters) -> None:
    said = (
        "Feb. 25 – Abby Boreen (Minnesota, 10-Day SPA) – Taylor Heise LTIR. "
        "Mar. 3 – Lauren Bench (Minnesota, Reserve) – Taylor Heise activated from LTIR."
    )
    # the feed calls her Taylor Fox in every season; the signings table links the old name to her id
    assert _stints(rosters, _post("2026-04-20", said)) == [
        ("Taylor Fox", date(2026, 2, 25), None, date(2026, 3, 3), None)
    ]


def test_transactions_rows_ids_and_trade_assets(rosters) -> None:
    df = _build(rosters, _post("2026-01-01"))["transactions"]
    assert df.schema == pl.Schema(rm.TRANSACTIONS_SCHEMA)
    rows = {r["player"] or r["asset"]: r for r in df.iter_rows(named=True)}
    assert (rows["Taylor Heise"]["player_id"], rows["Taylor Heise"]["date"]) == (21, date(2026, 6, 3))
    assert (rows["Erica Rieder"]["player_id"], rows["Erica Rieder"]["team_id"]) == (None, 8)  # before the Torrent's name
    assert (rows["Megan Carter"]["team_abbr"], rows["Megan Carter"]["previous_team"]) == ("SEA", "Minnesota Frost")
    assert rows["2026 third-round pick"]["type"] == "trade" and rows["2026 third-round pick"]["player_id"] is None


@pytest.mark.parametrize("name", ["news_2026.json", "transactions_2026.json", "transactions_2024.json"])
def test_a_missing_raw_file_builds_nothing(rosters, name) -> None:
    assert _build(rosters, _post("2026-01-01"), missing=(name,)) == {}
