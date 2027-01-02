# **fastRhockey-pwhl-data** <a href='https://fastRhockey.sportsdataverse.org/'><img alt="fastRhockey hex logo" src='https://raw.githubusercontent.com/sportsdataverse/fastRhockey/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Season-level PWHL data (play-by-play, box scores, shifts, rosters and more), rebuilt daily in season and read by the `fastRhockey` R package and `sportsdataverse` for Python.**

<!-- badges: start -->

[![daily build](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-data/daily_pwhl_python.yml?branch=main&label=daily%20build&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/daily_pwhl_python.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-data/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-data/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/fastRhockey-pwhl-data?style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/fastRhockey-pwhl-data?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-data)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

## **fastRhockey PWHL workflow diagram**

[`fastRhockey-pwhl-raw`](https://github.com/sportsdataverse/fastRhockey-pwhl-raw) stores one JSON file per game. This repository compiles those files into
one table per season and publishes them as GitHub releases on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
flowchart TB;
    subgraph A[fastRhockey-pwhl-raw];
        direction TB;
        A1[scripts/daily_pwhl_scraper.sh]-->A2[R/scrape_pwhl_raw.R];
    end;

    subgraph B[fastRhockey-pwhl-data];
        direction TB;
        B1[scripts/daily_pwhl_R_processor.sh]-->B2[R/pwhl_data_creation.R];
        B3[scripts/daily_pwhl_python_processor.sh]-->B4[python/pwhl_data_01_pbp_creation.py ... 19_publish.py];
        B5[scripts/pwhl_models.sh]-->B6[python/pwhl_model_01_xg_pbp.py];
    end;

    subgraph C[sportsdataverse Releases];
        direction TB;
        C1[pwhl_pbp];
        C2[pwhl_player_boxscores];
        C3[pwhl_rosters];
        C4[pwhl_schedules];
    end;

    A-->B;
    B-->C1;
    B-->C2;
    B-->C3;
    B-->C4;

    click C1 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp" _blank;
    click C2 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores" _blank;
    click C3 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters" _blank;
    click C4 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules" _blank;

```

## **What it produces**

Each release holds its season files as `parquet`, `rds` and `csv`. A season is the year it ends in: 2027 is 2026-27. The
`parquet` files of the season tables are also committed here under `pwhl/`. The expected-goals files are in the release only.

| Release tag | What it holds | Seasons | R | Python |
|---|---|---|---|---|
| [`pwhl_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp) | Every play | 2024 to current | `load_pwhl_pbp()` | `load_pwhl_pbp()` |
| [`pwhl_xg_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_xg_pbp) | One row per shot on net, with its expected goals | 2024 to current | `load_pwhl_xg_pbp()` | `load_pwhl_xg_pbp()` |
| [`pwhl_team_ratings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_ratings) | Each team's rating on every game date, from the games before it | 2024 to current | `load_pwhl_team_ratings()` | `pwhl_team_ratings()` computes them |
| [`pwhl_game_predictions`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_predictions) | Each played game's expected margin, total and win chance, from the ratings of its date | 2024 to current | `load_pwhl_game_predictions()` | `pwhl_predict_games()` computes them |
| [`pwhl_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules) | One row per game | 2024 to current | `load_pwhl_schedule()`, `load_pwhl_schedules()` | `load_pwhl_schedules()` |
| [`pwhl_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_boxscores) | One row per team per game | 2024 to current | `load_pwhl_team_box()` | `load_pwhl_team_boxscores()` |
| [`pwhl_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores) | One row per player per game | 2024 to current | `load_pwhl_player_box()` | `load_pwhl_player_boxscores()` |
| [`pwhl_skater_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_skater_boxscores) | One row per skater per game | 2024 to current | `load_pwhl_skater_box()` | `load_pwhl_skater_boxscores()` |
| [`pwhl_goalie_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_goalie_boxscores) | One row per goalie per game | 2024 to current | `load_pwhl_goalie_box()` | `load_pwhl_goalie_boxscores()` |
| [`pwhl_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters) | Team rosters | 2024 to current | `load_pwhl_rosters()` | `load_pwhl_rosters()` |
| [`pwhl_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_rosters) | Who dressed for each game | 2024 to current | `load_pwhl_game_rosters()` | `load_pwhl_game_rosters()` |
| [`pwhl_shifts`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shifts) | Every shift | 2024 to current | `load_pwhl_shifts()` | `load_pwhl_shifts()` |
| [`pwhl_scoring_summary`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_scoring_summary) | Goals and assists | 2024 to current | `load_pwhl_scoring_summary()` | `load_pwhl_scoring_summary()` |
| [`pwhl_penalty_summary`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_penalty_summary) | Penalties | 2024 to current | `load_pwhl_penalty_summary()` | `load_pwhl_penalty_summary()` |
| [`pwhl_shootout`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shootout) | Shootout attempts | 2026 to current | `load_pwhl_shootout()` | `load_pwhl_shootout()` |
| [`pwhl_shots_by_period`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shots_by_period) | Shots by period | 2024 to current | `load_pwhl_shots_by_period()` | `load_pwhl_shots_by_period()` |
| [`pwhl_three_stars`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_three_stars) | The three stars of each game | 2024 to current | `load_pwhl_three_stars()` | `load_pwhl_three_stars()` |
| [`pwhl_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_officials) | Referees and linesmen | 2024 to current | `load_pwhl_officials()` | `load_pwhl_officials()` |
| [`pwhl_game_info`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_info) | Venue, attendance and other game details | 2024 to current | `load_pwhl_game_info()` | `load_pwhl_game_info()` |
| [`pwhl_transactions`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_transactions) | Signings, trades and expansion picks, as the league lists them. 2025 has one trade table only: the league removed that season's signings | 2024 to current | — | `load_pwhl_transactions()` |
| [`pwhl_injured_reserve`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_injured_reserve) | Stints on long-term injured reserve, read from the clubs' announcements. An empty `activated_date` means no post mentions her return | 2024 to current | — | `load_pwhl_injured_reserve()` |

## **Usage**

### **Load the data**

In R:

```r
library(fastRhockey)

pbp <- load_pwhl_pbp(seasons = 2027)
player_box <- load_pwhl_player_box(seasons = 2025:2027)
```

In Python:

```python
from sportsdataverse.pwhl import load_pwhl_pbp

pbp = load_pwhl_pbp(seasons=[2027])
```

### **Rebuild it**

| Command | What it does |
|---|---|
| `bash scripts/daily_pwhl_python_processor.sh -s 2027 -e 2027` | Builds the season tables for the range, **publishes the releases** and commits the files |
| `PWHL_DATA_ARGS="-s 2027" bash scripts/pwhl_data.sh 02 05` | Runs the numbered stages you name. With no numbers it runs them all, and the last one, 19, **publishes** |

- **The processor needs a local copy of `fastRhockey-pwhl-raw`.** Set `PWHL_RAW_ROOT` to its folder.
- **The expected-goals release is built separately**, by `pwhl_xg_cron.yml` or `scripts/pwhl_models.sh`.
- **Ratings and predictions:** `pwhl_analytics.yml` refreshes the current season after each daily build. After a correction to a past season, run it by hand for that season with `upload` ticked. It then writes `pwhl_upcoming_predictions`, the forecasts of the season's games still to be played, from the league's live schedule. Win chances are close to home ice alone: on 336 games from 2023-24 to December 26, 2026 their Brier score is 0.242, against 0.250 for a coin.
- **Reprocess or recreate:** a build of the season tables always starts from the stored JSON in `fastRhockey-pwhl-raw` and never calls HockeyTech or the league site (only the upcoming forecasts do, for the schedule). To fetch a game again, run the scraper there.
- **Python builds the data.** `scripts/daily_pwhl_R_processor.sh` runs the older R build as a fallback.
- **Two places publish:** that script and `daily_pwhl_python.yml`. Each one skips a file that hasn't changed or that the other uploaded after it started.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
fastRhockey-pwhl-data/
├── R/   # R pipeline stages and publish toolchain
│   ├── 0000_create_fastRhockey_releases_init.R
│   ├── 0001_push_existing_release_data.R
│   ├── pwhl_data_creation.R
│   └── run_summary.R
├── docs/   # explainers, model reports and dataset docs
│   └── models/
├── logs/   # per-run logs (gitignored where large)
├── models/   # model artifacts, cards and the registry
├── pwhl/
│   ├── game_info/
│   ├── game_rosters/
│   ├── game_summary/
│   ├── goalie_box/
│   ├── officials/
│   ├── pbp/
│   ├── penalty_summary/
│   ├── player_box/
│   └── … 9 more
├── pwhl_model_publish.egg-info/
├── python/   # Python pipeline stages, numbered in build order
│   ├── pwhl_data_build/
│   ├── pwhl_model_publish/
│   ├── pwhl_model_publish.egg-info/
│   ├── pwhl_data_01_pbp_creation.py
│   ├── pwhl_data_02_shifts_creation.py
│   ├── pwhl_data_03_skater_box_creation.py
│   ├── pwhl_data_04_goalie_box_creation.py
│   ├── pwhl_data_05_team_box_creation.py
│   ├── pwhl_data_06_game_info_creation.py
│   ├── pwhl_data_07_game_rosters_creation.py
│   ├── pwhl_data_08_scoring_summary_creation.py
│   ├── pwhl_data_09_penalty_summary_creation.py
│   ├── pwhl_data_10_three_stars_creation.py
│   ├── pwhl_data_11_officials_creation.py
│   ├── pwhl_data_12_shots_by_period_creation.py
│   ├── pwhl_data_13_shootout_creation.py
│   └── … 5 more
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── daily_pwhl_R_processor.sh
│   ├── daily_pwhl_python_processor.sh   # droplet second publisher beside daily_pwhl_python.yml
│   ├── pwhl_data.sh
│   ├── pwhl_models.sh
│   └── render_model_docs.sh
└── tests/   # test suite
    ├── pwhl_data_build/
    ├── test_builders.py
    ├── test_model_manifest.py
    └── test_model_registry.py
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| [Model registry](models/REGISTRY.md) | model | artifact | gates | retrain, one row per published model | 2026-09-01 |
| [Model reports & cards](docs/models/) | 1 files, one per item | 2026-09-01 |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![daily_pwhl.yml](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/daily_pwhl.yml/badge.svg)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/daily_pwhl.yml) | on dispatch | 2026-07-18 |
| [![daily_pwhl_python.yml](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/daily_pwhl_python.yml/badge.svg)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/daily_pwhl_python.yml) | daily 09:00 UTC in Nov-Dec; daily 09:00 UTC in Jan-Mar; daily 09:00 UTC in Apr-May | never run |
| [![pwhl_xg_cron.yml](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/pwhl_xg_cron.yml/badge.svg)](https://github.com/sportsdataverse/fastRhockey-pwhl-data/actions/workflows/pwhl_xg_cron.yml) | daily 14:00 UTC in Jan-May; daily 14:00 UTC in Nov-Dec | never run |

| release tag | assets | size | last publish |
|---|---:|---:|---|
| [`pwhl_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp) | 14 | 23.0 MB | 2026-07-22 |
| [`pwhl_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores) | 13 | 1.3 MB | 2026-07-22 |
| [`pwhl_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters) | 13 | 0.2 MB | 2026-07-18 |
| [`pwhl_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules) | 19 | 0.4 MB | 2026-07-18 |

<!-- END GENERATED: status -->
- Updated daily during PWHL season (Nov-May) via GitHub Actions
- Triggered automatically by [fastRhockey-pwhl-raw](https://github.com/sportsdataverse/fastRhockey-pwhl-raw) on push
- Uploads processed datasets to [sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data) releases

## **Consumers**

The packages that read what this repo produces:

- **R:** [fastRhockey](https://fastRhockey.sportsdataverse.org): docs at <https://fastRhockey.sportsdataverse.org>
- **Python:** [`sportsdataverse.pwhl`](https://github.com/sportsdataverse/sportsdataverse-py): docs at <https://py.sportsdataverse.org>

Related repositories:

- [fastRhockey-pwhl-raw data repository (source: HockeyTech API)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw)
- [fastRhockey-nhl-raw data repository (source: NHL API)](https://github.com/sportsdataverse/fastRhockey-nhl-raw)
- [fastRhockey-nhl-data repository (source: NHL API)](https://github.com/sportsdataverse/fastRhockey-nhl-data)
- [fastRhockey-data legacy repository (archived; sources: NHL Stats API + PHF)](https://github.com/sportsdataverse/fastRhockey-data)

## **Stage inventory**

Every numbered pipeline stage in `python/` (auto-listed; run subsets with the `scripts/*.sh` drivers by number or name):

- `python/pwhl_data_01_pbp_creation.py`
- `python/pwhl_data_02_shifts_creation.py`
- `python/pwhl_data_03_skater_box_creation.py`
- `python/pwhl_data_04_goalie_box_creation.py`
- `python/pwhl_data_05_team_box_creation.py`
- `python/pwhl_data_06_game_info_creation.py`
- `python/pwhl_data_07_game_rosters_creation.py`
- `python/pwhl_data_08_scoring_summary_creation.py`
- `python/pwhl_data_09_penalty_summary_creation.py`
- `python/pwhl_data_10_three_stars_creation.py`
- `python/pwhl_data_11_officials_creation.py`
- `python/pwhl_data_12_shots_by_period_creation.py`
- `python/pwhl_data_13_shootout_creation.py`
- `python/pwhl_data_14_player_box_creation.py`
- `python/pwhl_data_15_rosters_creation.py`
- `python/pwhl_data_16_schedules_creation.py`
- `python/pwhl_data_17_transactions_creation.py`
- `python/pwhl_data_18_injured_reserve_creation.py`
- `python/pwhl_data_19_publish.py`
- `python/pwhl_model_01_xg_pbp.py`

Model release tags published from here: `pwhl_xg_pbp`, `pwhl_team_ratings`, `pwhl_game_predictions`

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/).** These are the checks `tests.yml` runs:

  ```sh
  uv sync --frozen --dev
  uv run --no-sync pytest -q
  uv run --no-sync ruff check python tests
  (for f in scripts/*.sh; do bash -n "$f" || exit 1; done)
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` uploads to `sportsdataverse-data`; the built-in `GITHUB_TOKEN` commits to this repository.
- **The model registry** is [`models/REGISTRY.md`](models/REGISTRY.md). `scripts/pwhl_models.sh` runs the expected-goals stages.
- Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the commit and pull request rules; run the checks above instead of its R package steps.

## **The SportsDataverse**

`fastRhockey-pwhl-data` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It builds the PWHL data that `fastRhockey` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/fastRhockey-pwhl-data.svg?color=eee&logo=github&style=for-the-badge&label=Star%20fastRhockey--pwhl--data&maxAge=2592000)](https://github.com/sportsdataverse/fastRhockey-pwhl-data)

## **Our Authors**

- [Ben Howell](https://x.com/BenHowell71)
  <a href="https://x.com/BenHowell71" target="blank"><img src="https://img.shields.io/twitter/follow/BenHowell71?color=blue&label=%40BenHowell71&logo=x&style=for-the-badge" alt="@BenHowell71" /></a>
  <a href="https://github.com/BenHowell71" target="blank"><img src="https://img.shields.io/github/followers/BenHowell71?color=eee&logo=Github&style=for-the-badge" alt="@BenHowell71" /></a>

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

Contributor: [Alyssa Longmuir](https://x.com/alyssastweeting).

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{fastRhockey_pwhl_data,
  author = {Howell, Ben and Gilani, Saiem},
  title = {fastRhockey-pwhl-data: PWHL data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/fastRhockey-pwhl-data},
  year = {2026}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
