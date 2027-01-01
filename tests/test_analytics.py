"""The PWHL analytics releases: holds, as-of wiring, and an uploader that skips unchanged assets.

Offline: sdv-py's PWHL functions and the gh chokepoint are monkeypatched; under test is this module's
contract -- each game date is priced from the snapshot as of that date, held tables never build or
upload, and the manifest lands after the files it names.
"""

import datetime as dt
import hashlib
import importlib
import json
import subprocess
from pathlib import Path

import polars as pl
import pytest
from pwhl_model_publish import analytics as an

D1, D2 = dt.date(2024, 11, 30), dt.date(2024, 12, 1)


def test_held_tables_are_never_selected():
    assert an.select_tags("all") == {
        "pwhl_special_teams_value",
        "pwhl_team_ratings",
        "pwhl_game_predictions",
        "pwhl_upcoming_predictions",
    }
    assert an.select_tags("pregame") == {"pwhl_team_ratings", "pwhl_game_predictions"}
    assert an.select_tags("pwhl_player_props,pwhl_goalie_gsax") == set()
    assert an.hold_reason(an.BY_TAG["pwhl_team_ratings"], 2023) is not None
    assert an.parse_seasons("2024:2026") == [2024, 2025, 2026] == an.parse_seasons("2024-2026")


def _schedule_and_info():
    schedule = pl.DataFrame(
        {
            "game_id": ["1", "2", "3", "4"],
            "game_type": ["regular", "regular", "playoffs", "preseason"],
            "home_team": ["Boston", "Toronto", "Boston", "Boston"],
            "away_team": ["Toronto", "Boston", "Toronto", "Toronto"],
            "game_date": ["Sat, Nov 30", "Sun, Dec 1", "Sun, Dec 1", "Fri, Nov 29"],
        }
    )
    info = pl.DataFrame(
        {
            "game_id": [1, 2, 3, 4],
            "game_date_iso": [
                "2024-11-30T14:00:00-05:00",
                "2024-12-01T19:00:00-05:00",
                "2024-12-01T19:30:00-05:00",
                "2024-11-29T19:00:00-05:00",
            ],
        }
    )
    return schedule, info


def test_season_games_dates_from_game_info_and_drops_preseason():
    games = an.season_games(*_schedule_and_info())
    assert games["game_id"].to_list() == [1, 2, 3]
    assert games["game_date"].to_list() == [D1, D2, D2]
    assert games.schema["game_id"] == pl.Int64


class _Inputs:
    def __init__(self):
        self.schedule, self.info = _schedule_and_info()

    def get(self, name, season):
        return {"load_pwhl_schedules": self.schedule, "load_pwhl_game_info": self.info}[name]

    def one(self, name):
        return lambda season, *a, **kw: pl.DataFrame()


def test_each_game_date_is_priced_from_its_own_as_of_snapshot(monkeypatch):
    tr = importlib.import_module("sportsdataverse.pwhl.pwhl_team_ratings")
    market = importlib.import_module("sportsdataverse.pwhl.pwhl_market")
    seen = {"ratings": [], "predict": []}

    def ratings(season, as_of_date=None, **_):
        seen["ratings"].append(as_of_date)
        if as_of_date <= D1:
            return pl.DataFrame(schema={"season": pl.Int64, "team": pl.String, "adj_xgf": pl.Float64})
        return pl.DataFrame(
            {"season": [2025, 2025], "team": ["Boston", "Toronto"], "adj_xgf": [float(as_of_date.day)] * 2}
        )

    def predict(games, snap, **_):
        seen["predict"].append((games["game_id"].to_list(), snap["adj_xgf"][0]))
        return games.select("game_id", "home_team", "away_team").with_columns(home_win_prob=pl.lit(0.5))

    monkeypatch.setattr(tr, "pwhl_team_ratings", ratings)
    monkeypatch.setattr(market, "pwhl_predict_games", predict)
    out = an.build_pregame(2025, _Inputs(), {"pwhl_team_ratings", "pwhl_game_predictions"}, log=lambda *_: None)
    assert seen["ratings"] == [D1, D2]
    assert seen["predict"] == [([2, 3], float(D2.day))]
    assert out["pwhl_game_predictions"]["as_of_date"].to_list() == [D2, D2]
    assert out["pwhl_team_ratings"]["as_of_date"].unique().to_list() == [D2]


def test_a_team_without_a_rating_is_priced_null_not_nan():
    """The reason ``pwhl_game_predictions`` was held until December 2026."""
    from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games

    snap = pl.DataFrame({"team": ["Boston", "Toronto"], "adj_xgf": [1.7, 1.6], "adj_xga": [1.6, 1.6]})
    games = pl.DataFrame(
        {
            "game_id": [1, 2],
            "home_team": ["Boston", "Detroit"],
            "away_team": ["Toronto", "Boston"],
            "neutral_site": [False, False],
        }
    )
    p = pwhl_predict_games(games, snap).sort("game_id")
    assert p["home_win_prob"].is_nan().sum() == 0
    assert p["home_win_prob"].is_null().to_list() == [False, True]


def _upcoming(monkeypatch, result):
    market = importlib.import_module("sportsdataverse.pwhl.pwhl_market")

    def fake(season):
        if isinstance(result, Exception):
            raise result
        return result.with_columns(season=pl.lit(season, dtype=pl.Int64))

    monkeypatch.setattr(market, "pwhl_upcoming_predictions", fake)


def _build_upcoming(tmp_path, seasons):
    return an.build(seasons, {"pwhl_upcoming_predictions"}, tmp_path, inputs=an.SeasonInputs(), log=lambda *_: None)


def test_only_the_season_being_played_has_upcoming_games(tmp_path, monkeypatch):
    assert an.season_being_played(dt.date(2026, 7, 31)) == 2026
    assert an.season_being_played(dt.date(2026, 8, 1)) == 2027
    monkeypatch.setattr(an, "season_being_played", lambda: 2027)
    _upcoming(monkeypatch, pl.DataFrame({"game_id": [1, 2]}))
    report = _build_upcoming(tmp_path, [2026, 2027])["pwhl_upcoming_predictions"]
    assert report == {2026: "only the season being played has games to come", 2027: 2}
    assert not an.asset_path(tmp_path, "pwhl_upcoming_predictions", 2026, "parquet").exists()


def test_the_last_game_played_empties_the_upcoming_table(tmp_path, monkeypatch, gh):
    tag = "pwhl_upcoming_predictions"
    monkeypatch.setattr(an, "season_being_played", lambda: 2027)
    _upcoming(monkeypatch, pl.DataFrame({"game_id": [1, 2]}))
    _build_upcoming(tmp_path, [2027])
    an.upload_tag(tmp_path, tag, [2027])
    _upcoming(monkeypatch, pl.DataFrame(schema={"game_id": pl.Int64}))
    _build_upcoming(tmp_path, [2027])
    assert f"{tag}_2027.rds" in an.upload_tag(tmp_path, tag, [2027])
    left = pl.read_parquet(an.asset_path(tmp_path, tag, 2027, "parquet"))
    assert left.shape == (0, 2)
    assert json.loads(gh["manifest"])["seasons"]["2027"]["rows"] == 0


def test_no_games_published_yet_builds_no_upcoming_table(tmp_path, monkeypatch):
    from sportsdataverse.errors import AssetFetchError, NoDataError

    monkeypatch.setattr(an, "season_being_played", lambda: 2028)
    _upcoming(monkeypatch, NoDataError("404"))
    assert _build_upcoming(tmp_path, [2028]) == {"pwhl_upcoming_predictions": {2028: 0}}
    assert not list(tmp_path.rglob("*2028*"))
    _upcoming(monkeypatch, AssetFetchError("503"))  # a failed fetch is not "no games"
    with pytest.raises(AssetFetchError):
        _build_upcoming(tmp_path, [2028])


def test_each_release_names_its_r_loader():
    assert an.PKG_FUNCTION["pwhl_game_predictions"] == "fastRhockey::load_pwhl_game_predictions()"
    assert set(an.PKG_FUNCTION) == an.select_tags("all")


@pytest.fixture
def gh(monkeypatch):
    state = {"remote": {}, "calls": [], "manifest": "{}", "fail_on": None}

    def fake_gh(args):
        state["calls"].append(args[:2])
        if args[:2] == ["release", "download"]:
            return state["manifest"]
        if args[:2] == ["release", "upload"]:
            path = an.Path(args[3])
            if state["fail_on"] and path.name.endswith(state["fail_on"]):
                raise RuntimeError("upload failed")
            if path.suffix == ".json":
                state["manifest"] = path.read_text(encoding="utf-8")
            state["remote"][path.name] = an._sha256(path)
        return ""

    monkeypatch.setattr(an, "_gh", fake_gh)
    monkeypatch.setattr(an, "release_digests", lambda tag, repo: dict(state["remote"]))
    monkeypatch.setattr(an, "upload_release_sidecars", lambda tag, **kw: state["calls"].append(["sidecars"]))
    monkeypatch.setattr(an, "_sdv_py_source", lambda: "sportsdataverse/sportsdataverse-py@abcdef1234567890")
    monkeypatch.setattr(an, "_producer_source", lambda: "sportsdataverse/fastRhockey-pwhl-data@0")
    return state


def _built(tmp_path, tag, season, value=1.0):
    df = pl.DataFrame({"season": [season], "team": ["Boston"], "v": [value]})
    an.write_tag_season(df, tmp_path, tag, season, stamped_at=dt.datetime(2026, 11, 30, tzinfo=dt.timezone.utc))


def test_upload_manifest_last_then_skip_when_unchanged(tmp_path, gh):
    tag = "pwhl_team_ratings"
    _built(tmp_path, tag, 2025)
    sent = an.upload_tag(tmp_path, tag, [2025])
    assert sent == [f"{tag}_2025.rds", f"{tag}_2025.csv", f"{tag}_2025.parquet", f"{tag}_manifest.json"]
    assert gh["calls"][-2:] == [["sidecars"], ["release", "upload"]]  # the manifest closes the release
    m = json.loads((tmp_path / tag / f"{tag}_manifest.json").read_text(encoding="utf-8"))
    assert m["seasons"]["2025"]["rows"] == 1 and m["version"] == "abcdef123456"
    gh["calls"].clear()
    _built(tmp_path, tag, 2025)  # rebuilt: same parquet, new rds write time
    assert an.upload_tag(tmp_path, tag, [2025]) == []
    assert gh["calls"] == [["release", "download"]]


def test_a_stopped_upload_is_finished_by_the_next_run(tmp_path, gh):
    tag = "pwhl_game_predictions"
    _built(tmp_path, tag, 2024)
    an.upload_tag(tmp_path, tag, [2024])
    _built(tmp_path, tag, 2025)
    gh["fail_on"] = "_manifest.json"
    with pytest.raises(RuntimeError):
        an.upload_tag(tmp_path, tag, [2025])
    assert f"{tag}_2025.parquet" in gh["remote"]  # the data is up, the manifest does not name it
    gh["fail_on"] = None
    assert an.upload_tag(tmp_path, tag, [2025])[-1] == f"{tag}_manifest.json"
    assert set(json.loads(gh["manifest"])["seasons"]) == {"2024", "2025"}
    assert an.upload_tag(tmp_path, tag, [2024, 2025]) == []


def test_dry_run_uploads_nothing(tmp_path, gh):
    tag = "pwhl_team_ratings"
    _built(tmp_path, tag, 2025)
    assert an.upload_tag(tmp_path, tag, [2025], dry_run=True)[-1] == f"{tag}_manifest.json"
    assert gh["remote"] == {} and ["sidecars"] not in gh["calls"]


@pytest.mark.parametrize("err", ["release not found", "gh: HTTP 502", ""])
def test_a_manifest_that_could_not_be_read_is_not_an_empty_one(monkeypatch, err):
    import subprocess

    def fail(args):
        raise subprocess.CalledProcessError(1, "gh", stderr=err)

    monkeypatch.setattr(an, "_gh", fail)
    with pytest.raises(subprocess.CalledProcessError):
        an._remote_manifest("t", "o/r")
    monkeypatch.setattr(an, "_gh", lambda args: "")
    with pytest.raises(ValueError):
        an._remote_manifest("t", "o/r")
    err = "no assets match the file pattern"
    monkeypatch.setattr(an, "_gh", fail)
    assert an._remote_manifest("t", "o/r") == {}


def test_a_rate_limit_whose_ids_hold_404_is_not_a_missing_release(monkeypatch):
    import subprocess

    import pytest
    from pwhl_model_publish import analytics as mod

    err = "gh: API rate limit exceeded for user ID 14043. (HTTP 403)"

    def run(args, **kwargs):
        if kwargs.get("check"):
            raise subprocess.CalledProcessError(1, args, "", err)
        return subprocess.CompletedProcess(args, 1, "", err)

    monkeypatch.setattr(mod.subprocess, "run", run)
    with pytest.raises((RuntimeError, subprocess.CalledProcessError)):
        mod.release_digests("t", "o/r")


_UPLOAD = ["release", "upload", "t", "d/f.csv", "--repo", "o/r", "--clobber"]


class _GitHub:
    """Answers ``gh`` from a list of upload errors (None = it landed) and the release's assets.

    ``stuck`` holds the unfinished ones: as on GitHub, an upload of such a name is a 422.
    """

    def __init__(self, monkeypatch, errors, stuck=(), done=()):
        self.errors, self.stuck, self.done = iter(errors), dict(stuck), dict(done)
        self.asked, self.slept = [], []
        monkeypatch.setattr(an.subprocess, "run", self.run)
        monkeypatch.setattr(an.time, "sleep", self.slept.append)

    def run(self, cmd, **_kwargs):
        out = ""
        if cmd[1] == "release":
            self.asked.append(cmd)
            taken = Path(cmd[4]).name in self.stuck.values() and "HTTP 422: Validation Failed"
            if error := taken or next(self.errors):
                raise subprocess.CalledProcessError(1, cmd, "", error)
        elif "DELETE" in cmd:
            del self.stuck[cmd[-1].rsplit("/", 1)[1]]
        elif "--paginate" in cmd:
            out = "".join(f"{i}\tstarter\tnull\t{n}\n" for i, n in self.stuck.items())
            out += "".join(f"9\tuploaded\tsha256:{d}\t{n}\n" for n, d in self.done.items())
        else:
            out = "357060675\n"
        return subprocess.CompletedProcess(cmd, 0, out, "")


@pytest.mark.parametrize(
    ("args", "error", "tries"),
    [
        (_UPLOAD, "HTTP 500 (https://api.github.com/repos/o/r/releases/assets/977485192)", 3),
        (_UPLOAD, "HTTP 422: Validation Failed", 1),
        (_UPLOAD, "HTTP 404: Not Found", 1),
        (["release", "create", "t", "--repo", "o/r"], "HTTP 502", 1),
    ],
)
def test_only_an_uploads_server_error_is_repeated(monkeypatch, args, error, tries):
    """--clobber deletes first: a 5xx in between leaves the file off its release."""
    gh = _GitHub(monkeypatch, [error] * 3)
    with pytest.raises(subprocess.CalledProcessError):
        an._gh(args)
    assert gh.asked == [["gh", *args]] * tries
    assert gh.slept == list(an._UPLOAD_RETRY_WAITS)[: tries - 1]


def test_an_upload_that_lands_on_the_second_try_counts(monkeypatch):
    gh = _GitHub(monkeypatch, ["HTTP 502", None])
    an._gh(_UPLOAD)
    assert gh.asked == [["gh", *_UPLOAD]] * 2


@pytest.mark.parametrize("first", ["HTTP 502", "HTTP 422: Validation Failed"])
def test_a_half_uploaded_asset_is_cleared_before_the_repeat(monkeypatch, first):
    gh = _GitHub(monkeypatch, [None], stuck={"2": "g.csv"})
    answer, tries = gh.run, []

    def run(cmd, **kwargs):
        if cmd[1] == "release" and not tries.append(cmd) and len(tries) == 1:
            gh.stuck["1"] = "f.csv"  # dropped midway
            raise subprocess.CalledProcessError(1, cmd, "", first)
        return answer(cmd, **kwargs)

    monkeypatch.setattr(an.subprocess, "run", run)
    an._gh(_UPLOAD)
    assert gh.stuck == {"2": "g.csv"}  # another file's asset is not this upload's to delete
    assert len(tries) == 2 and gh.slept == [an._UPLOAD_RETRY_WAITS[0]]


@pytest.mark.parametrize(("same", "tries"), [(True, 1), (False, 2)])
def test_a_file_github_took_despite_the_5xx_is_not_sent_again(monkeypatch, tmp_path, same, tries):
    f = tmp_path / "f.csv"
    f.write_text("a")
    digest = hashlib.sha256(b"a" if same else b"old").hexdigest()
    gh = _GitHub(monkeypatch, ["HTTP 502", None], done={"f.csv": digest})
    an._gh(["release", "upload", "t", str(f), "--repo", "o/r", "--clobber"])
    assert len(gh.asked) == tries


def test_the_xg_publisher_repeats_its_uploads_too(monkeypatch, tmp_path):
    (tmp_path / "f.csv").write_text("a")
    gh = _GitHub(monkeypatch, ["HTTP 502", None] + [None] * 9)
    artifacts = importlib.import_module("pwhl_model_publish.artifacts")
    artifacts.upload_artifacts(tmp_path, "t", "o/r", pattern="*.csv", exists_check=lambda *_: True)
    assert [c[4] for c in gh.asked[:2]] == [str(tmp_path / "f.csv")] * 2
