"""Transactions and injured-reserve stints, from the league site's pages that pwhl-raw stage 04 saves.

``transactions``: one row per signing, per expansion pick and per asset received in a trade, as the league lists them.
``injured_reserve``: one row per stint on long-term injured reserve (LTIR), read from the clubs' announcements. The
league publishes no LTIR list, so a move no post mentions is missing here, and a stint without ``activated_date`` is
one whose end no post mentions (often because the season ended first).
"""

from __future__ import annotations

import json
import logging
import re
import unicodedata
from datetime import date
from pathlib import Path

import polars as pl

log = logging.getLogger(__name__)

RAW_DIR = "pwhl/json/transactions"
FIRST_SEASON = 2024
MOVES: tuple[str, ...] = ("transactions", "injured_reserve")

TRANSACTIONS_SCHEMA = {
    "season": pl.Int32, "date": pl.Date, "type": pl.String, "team_id": pl.Int64, "team": pl.String,
    "team_abbr": pl.String, "player_id": pl.Int64, "player": pl.String, "position": pl.String, "asset": pl.String,
    "previous_team": pl.String, "contract_type": pl.String, "trade_number": pl.Int32, "url": pl.String,
}  # fmt: skip
INJURED_RESERVE_SCHEMA = {
    "season": pl.Int32, "player_id": pl.Int64, "player": pl.String, "team_id": pl.Int64, "team": pl.String,
    "team_abbr": pl.String, "placed_date": pl.Date, "retroactive_to": pl.Date, "activated_date": pl.Date,
    "injury": pl.String, "placed_url": pl.String, "activated_url": pl.String,
}  # fmt: skip

_MONTHS = {m: i for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split(), 1)}
_DAY = r"(Jan|Feb|Mar|Apr|May|June?|July?|Aug|Sept?|Oct|Nov|Dec)[a-z]*\.?\s+(\d{1,2})"
_LTIR = re.compile(
    r"(?:long[\s-]*term[\s-]*)?injur(?:ed|y)[\s-]+reserve(?:\s+list)?(?:\s*\(LTIR\))?|\bLTIR\b(?:\s+list)?", re.I
)
_INJURY = re.compile(r"\b((?:upper|lower)[\s-]+body|knee|illness)\b(?:\s+injury)?", re.I)
_RETRO = re.compile(r"(?:retroactive(?:ly)?\s+to|effective)\s+" + _DAY, re.I)
#: "on LTIR" in a look back is not news about today.
_PAST = re.compile(
    r"return|miss(?:ed|ing)|stint|spent|last season|season ending|previous|began the|beginning the|start(?:ed|ing) (?:her|the)",
    re.I,
)


def _plain(name: str) -> str:
    """Text without accents, case, hyphens or curly quotes: "Ann-Renée Desbiens" is also "Ann Renée Desbiens"."""
    text = unicodedata.normalize("NFKD", re.sub("[‐‑-]", " ", name.replace("’", "'")))
    return re.sub(r"\s+", " ", "".join(c for c in text if not unicodedata.combining(c))).strip().lower()


class Players:
    """Player ids and teams by name: every season's rosters, then every season's transactions tables.

    The feed renames a player in all seasons at once (Taylor Heise is Taylor Fox since 2026), while a post keeps the
    name of its day. The tables link that older name to the same id, so ``key`` maps both to the roster's name.
    """

    def __init__(self, rosters: pl.DataFrame, pages: dict[int, list[dict]]):
        self.ids: dict[str, int] = {}
        self.names: dict[str, str] = {}
        self.key: dict[str, str] = {}
        self.teams: dict[tuple[int, str], list[tuple]] = {}
        self.team_rows: dict[str, tuple] = {}
        clash: set[str] = set()
        for r in rosters.sort("season").iter_rows(named=True):
            name = f"{r['first_name']} {r['last_name']}".strip()
            key, team = _plain(name), (r["team_id"], r["team"], r["team_abbr"])
            if self.ids.get(key, r["player_id"]) != r["player_id"]:
                clash.add(key)
            self.ids[key], self.names[key] = r["player_id"], name
            on = self.teams.setdefault((r["season"], key), [])
            if team not in on:
                on.append(team)
            self.team_rows[_plain(r["team"])] = team
        for key in clash:  # two players, one name: the name alone identifies neither
            log.warning("%s is two players; left without an id where the page has no link", key)
            self.ids.pop(key)
        by_id = {pid: key for key, pid in self.ids.items()}
        for season, tables in pages.items():
            for t in (t for t in tables if "Player" in t["columns"]):
                for row, links in zip(t["rows"], t["links"]):
                    r = dict(zip(t["columns"], row))
                    name = r["Player"].split("\n")[0]
                    key, pid = _plain(name), linked_id(links)
                    if pid:
                        self.ids.setdefault(key, pid)
                    self.key[key] = key if key in self.names else by_id.get(pid, key)
                    key = self.key[key]
                    self.names.setdefault(key, name)
                    self.teams.setdefault((season, key), [self.team(r.get("Team") or r.get("Expansion Team"))])
        self.key |= {k: k for k in self.names}

    def team(self, name: str | None) -> tuple:
        """``(team_id, team, team_abbr)``. A new club is "PWHL Seattle" until it is named the Seattle Torrent."""
        key = _plain(name or "")
        city = re.sub("^pwhl (?:las )?", "", key)
        row = self.team_rows.get(key) or next((t for k, t in self.team_rows.items() if k.startswith(city + " ")), None)
        return (row[0], name, row[2]) if row and key else (None, name, None)

    def player_id(self, name: str) -> int | None:
        """By name, and for ``Caroline "KK" Harvey`` also as KK Harvey."""
        return self.ids.get(_plain(name)) or self.ids.get(_plain(re.sub(r'.*[“"](\w+)[”"]', r"\1", name)))

    def team_in(self, text: str) -> tuple:
        """The first club a (plain) text names."""
        at = sorted((text.find(k), t) for k, t in self.team_rows.items() if k in text)
        return at[0][1] if at else (None, None, None)


def linked_id(links: list[str]) -> int | None:
    return next((int(m[1]) for a in links if (m := re.search(r"/player/(\d+)", a))), None)


def _date(text: str | None) -> date | None:
    m = re.search(r"([A-Z][a-z]{2})[a-z]*\.? (\d{1,2}), (\d{4})", text or "")
    return date(int(m[3]), _MONTHS[m[1].lower()], int(m[2])) if m and m[1].lower() in _MONTHS else None


def _rows(season: int, rows: list[dict], schema: dict) -> pl.DataFrame:
    return pl.DataFrame([{**dict.fromkeys(schema), "season": season, **r} for r in rows], schema=schema, orient="row")


def transactions(season: int, tables: list[dict], players: Players) -> pl.DataFrame:
    out: list[dict] = []
    for t in tables:
        cols, head = t["columns"], f"{t['section']} {t['heading']}".lower()
        if cols[:4] == ["Team 1", "Receives", "Team 2", "Receives"]:
            for n, (row, links) in enumerate(zip(reversed(t["rows"]), reversed(t["links"])), 1):
                for team, got, other in ((row[0], row[1], row[2]), (row[2], row[3], row[0])):
                    out += [
                        {
                            **_trade_asset(asset, players), "type": "trade", "trade_number": n, "date": _date(row[4]),
                            "previous_team": other, "url": links[-1] if links else None, "_team": team,
                        }
                        for asset in re.split(r"\n|, (?![^(]*\))", got)
                        if asset.strip()
                    ]  # fmt: skip
        elif cols == ["Team", "Inaugural Free Agency Signings"]:
            out += [
                {"type": "signing", "contract_type": "Inaugural Free Agency", "player": name, "_team": row[0]}
                for row in t["rows"]
                for name in row[1].split("\n")
            ]
        elif "Player" in cols and ("Team" in cols or "Expansion Team" in cols):
            kind = "expansion_draft" if "Expansion Team" in cols else "signing"
            for row, links in zip(t["rows"], t["links"]):
                r = dict(zip(cols, row))
                posts = [a for a in links if "/news/" in a]
                out.append(
                    {
                        "type": "expansion_signing" if kind == "signing" and "expansion" in head else kind,
                        "date": _date(r.get("Date")), "player": r["Player"].replace("\n", " "),
                        "player_id": linked_id(links), "position": r.get("Position"),
                        "previous_team": (r.get("Previous Team") or "").replace("\n", "; ") or None,
                        "contract_type": r.get("Contract Type") or r.get("Contract Term Length"),
                        "url": posts[-1] if posts else None, "_team": r.get("Team") or r.get("Expansion Team"),
                    }
                )  # fmt: skip
        elif "Forwards" not in cols:  # the 2023-24 opening rosters are on the page too: not moves
            log.warning("transactions %s: unknown table %r %s, skipped", season, t["heading"], cols)
    for r in out:
        r["team_id"], r["team"], r["team_abbr"] = players.team(r.pop("_team"))
        if r.get("player") and not r.get("player_id"):
            r["player_id"] = players.player_id(r["player"])
    df = _rows(season, out, TRANSACTIONS_SCHEMA)
    return df.sort("date", descending=True, nulls_last=True, maintain_order=True)


def _trade_asset(text: str, players: Players) -> dict:
    """``"F Kristin O'Neill"`` -> the player; a draft pick or "future considerations" stays text only."""
    text = text.strip()
    name = re.sub(r"^(?:F|D|G|Rights to(?: Draft Pick)?)\s+|\s*\((?:F|D|G|Signing Rights)\)", "", text)
    if "round pick" in text.lower() or _plain(name) not in players.key:
        return {"asset": text}
    pos = re.match(r"([FDG]) ", text)
    return {"asset": text, "player": name, "position": pos[1] if pos else None}


def _mentions(post: dict, season: int, players: Players, known: dict[str, str]) -> list[dict]:
    """What one post says about LTIR: ``{key, kind, date, explicit, retro, injury}`` per player and sentence."""
    plain = _plain(" ".join([post["title"] or "", *post["sentences"]]))
    here = {n.split(" ", 1)[1]: k for n, k in known.items() if " " in n and n in plain}
    short = {**known, **here}  # a last name means the player named here
    titled = {k for last, k in here.items() if last in _plain(post["title"] or "")}
    forms = sorted({n for n in short if len(n) > 2}, key=len, reverse=True)
    names = re.compile(r"(?<![\w-])(" + "|".join(map(re.escape, forms)) + r")(?![\w-])") if forms else None
    she = next(iter(titled)) if len(titled) == 1 else None
    out, about = [], []
    for piece in _pieces([post["title"] or "", *post["sentences"]]):
        dated = re.match(_DAY + r"\s+[–-]", piece)
        when = _on(dated, season) if dated else date.fromisoformat(post["date"])
        low = re.sub(r"\bplace bell\b(?! on)", "the arena", _plain(piece))
        low = re.sub(r", who (?:(?!ltir|reserve)[^,])*,", ",", low)  # "Carter, who won it alongside Knoll, was activated"
        found = [(m.start(), m.end(), short[m[1]]) for m in names.finditer(low)] if names else []
        retro, hurt = _RETRO.search(low), _INJURY.search(low)
        several = len({f[2] for f in found}) > 1

        def details(key: str) -> dict:
            """The date and injury said of a player: in a sentence about several, the words up to the next name."""
            r, h = retro, hurt
            if several:
                start = next((f[1] for f in found if f[2] == key), 0)
                end = next((f[0] for f in found if f[0] > start), len(low))
                r, h = _RETRO.search(low[start:end]), _INJURY.search(low[start:end])
            return {"retro": _on(r, season) if r else None, "injury": _injury(h)}

        got = []
        listed = re.match(r"\W*ltir\s*\(\d+\)", low)
        for m in _LTIR.finditer(low):
            before = low[: m.start()].rstrip()
            ahead = [f for f in found if f[1] <= m.start()]
            if listed:
                got += [(f[2], "on") for f in found]
                break
            if re.search(r"\b(?:from|off|off of)(?: [\w']+){0,2}$", before):
                verbs = [v.end() for v in re.finditer(r"activat\w*|return\w*", before)]
                kind = "activated"
            elif re.search(r"\b(?:on|to)(?: [\w'\-]+){0,3}$", before):
                verbs = [v.end() for v in re.finditer(r"\bplac(?:ed|es?|ing|ement)\b", before)]
                kind = "placed" if verbs else "on"
                if re.search(r"\bafter missing\b|\bhad been\b", before):
                    kind = "activated"
                elif kind == "placed" and re.search(r"\bwith [^,]*\bplaced\b[^,]*$", before):
                    kind = "on"  # "signed today with Girard placed on LTIR", today or in a look back
            elif ahead and re.fullmatch(r"(?: \([\w .]+,)?\s*\(?", low[ahead[-1][1] : m.start()]):
                verbs, kind = [], "placed" if dated else "on"
            else:
                continue
            after_verb = [f for f in ahead if verbs and f[0] >= verbs[-1]]
            who = [f[2] for f in after_verb] or _last_list(low, ahead)
            if ahead and low[ahead[-1][1] :].startswith(" (") and ")" not in low[ahead[-1][1] : m.start()]:
                who = [ahead[-1][2]]  # "Maschmeyer (backup tonight) and Nurse (on LTIR)": hers alone
            if not who and she and re.search(r"\bshe\b", before):
                who = [she]
            past = bool(_PAST.search(before)) or bool(re.search(r"\bwas placed\b|previously", before))
            got += [(k, "was" if kind != "activated" and past else kind) for k in who]
        for k, kind in got:
            out.append({"key": k, "kind": kind, "date": when, **details(k)})
        if not got and (retro or hurt) and not several:
            about.append((found[0][2] if found else None, when, details("")))
    movers = {e["key"] for e in out}
    for key, when, said in about:  # "Her LTIR status is retroactive to Dec. 14.": the one player the post moves
        key = key or (next(iter(movers)) if len(movers) == 1 else she)
        if key:
            out.append({"key": key, "kind": "detail", "date": when, **said})
    return out


def _pieces(sentences: list[str]) -> list[str]:
    """Sentences, and the entries of a "Jan. 14 – ... Feb. 1 – ..." summary one by one."""
    return [p for s in sentences for p in re.split(rf"(?=\b(?:{_DAY.replace('(', '(?:')})\s+[–-]\s)", s) if p]


def _last_list(low: str, found: list[tuple]) -> list[str]:
    """The last name before the verb, and the ones joined to it: "Marchment and Lásková will begin ..."."""
    out = [f[2] for f in found[-1:]]
    for prev, cur in zip(reversed(found[:-1]), reversed(found)):
        if not re.fullmatch(r"(?: \([^)]*\))?(?:,| and|, and)(?: [a-z]+){0,2} ", low[prev[1] : cur[0]]):
            break
        out.append(prev[2])
    return out


def _on(m: re.Match, season: int) -> date:
    """A month and day inside a season: July on is its first calendar year."""
    month = _MONTHS[m[1][:3].lower()]
    return date(season - (month >= 7), month, int(m[2]))


def _injury(m: re.Match | None) -> str | None:
    if not m:
        return None
    word = re.sub(r"\s+", "-", m[1].lower())
    return word if word == "illness" else f"{word} injury"


def injured_reserve(season: int, posts: list[dict], players: Players) -> pl.DataFrame:
    """Stints per player: the first post that puts a player on the list opens one, an activation closes it."""
    known = dict(players.key)
    last: dict[str, set[str]] = {}
    for (year, key), _ in players.teams.items():
        if year == season:
            last.setdefault(key.split(" ", 1)[-1], set()).add(key)
    known |= {surname: next(iter(keys)) for surname, keys in last.items() if len(keys) == 1 and surname not in known}

    # June to October is signings and look backs: nobody goes on the list before camp opens in November
    events = [
        {**m, "url": p["url"]}
        for p in posts
        if not 6 <= int(p["date"][5:7]) <= 10
        for m in _mentions(p, season, players, known)
    ]
    rank = {"activated": 0, "placed": 1, "on": 1, "was": 2, "detail": 3}
    events.sort(key=lambda e: (e["date"], rank[e["kind"]]))
    stints: dict[str, list[dict]] = {}
    for e in events:
        mine = stints.setdefault(e["key"], [])
        current = mine[-1] if mine else None
        active = current is not None and current["activated_date"] is None
        if e["kind"] == "activated":
            if active:
                current |= {"activated_date": e["date"], "activated_url": e["url"]}
            elif current is None:  # no post said when she went on
                mine.append({"activated_date": e["date"], "activated_url": e["url"]})
                current = mine[-1]
            else:
                continue
        elif e["kind"] in ("placed", "on") and not active:
            if current and (e["kind"] == "on" or e["date"] == current["activated_date"]):
                continue  # only an announcement opens a second stint
            mine.append({"placed_date": e["date"], "placed_url": e["url"], "activated_date": None})
            current = mine[-1]
        if current is not None:
            if e["retro"] and not current.get("retroactive_to") and e["retro"] <= (current.get("placed_date") or e["date"]):
                current["retroactive_to"] = e["retro"]
            if e["injury"] and not current.get("injury"):
                current["injury"] = e["injury"]
    text = {p["url"]: _plain(" ".join([p["title"] or "", p["url"], *p["sentences"]])) for p in posts}
    rows = []
    for key, mine in stints.items():
        teams = players.teams.get((season, key)) or [(None, None, None)]
        for s in mine:
            said = text.get(s.get("placed_url") or s["activated_url"], "")
            team = next((t for t in teams if t[1] and _plain(t[1]) in said), teams[-1])
            if team[0] is None:
                team = players.team_in(said)
            rows.append(
                {**s, "player_id": players.ids.get(key), "player": players.names[key],
                 "team_id": team[0], "team": team[1], "team_abbr": team[2]}
            )  # fmt: skip
    df = _rows(season, rows, INJURED_RESERVE_SCHEMA)
    return df.sort(pl.coalesce("placed_date", "activated_date"), "player", descending=[True, False])


def build(season: int, read, rosters: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """Both datasets of a season; ``read(path)`` returns a raw file's bytes, or None when it is missing or unreadable.

    Every season's page names players, so with any file missing nothing is built: what is published stays as it is.
    """
    last = max(season, int(rosters["season"].max()))
    saved = {y: read(f"{RAW_DIR}/transactions_{y}.json") for y in range(FIRST_SEASON, last + 1)}
    posts = read(f"{RAW_DIR}/news_{season}.json")
    if missing := [y for y, page in saved.items() if not page] + ([] if posts else ["news"]):
        log.warning("roster moves %s not built: no raw file for %s", season, missing)
        return {}
    pages = {y: json.loads(page)["tables"] for y, page in saved.items()}
    players = Players(rosters, pages)
    out = {
        "transactions": transactions(season, pages.get(season, []), players),
        "injured_reserve": injured_reserve(season, json.loads(posts), players),
    }
    return {k: df for k, df in out.items() if df.height}


def all_rosters(out_dir: str | Path) -> pl.DataFrame:
    """Every season's rosters in the output tree: a player who moved or sat out is named in another season."""
    cols = ["season", "player_id", "first_name", "last_name", "team_id", "team", "team_abbr"]
    files = sorted((Path(out_dir) / "rosters" / "parquet").glob("rosters_*.parquet"))
    if not files:
        raise FileNotFoundError(f"no rosters under {out_dir}: build the rosters stage first")
    frames = [pl.read_parquet(f).select(cols).cast({"season": pl.Int32, "player_id": pl.Int64, "team_id": pl.Int64}) for f in files]
    return pl.concat(frames).unique(maintain_order=True)
