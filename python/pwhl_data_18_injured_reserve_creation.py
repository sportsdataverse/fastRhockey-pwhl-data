"""Stage 18 — pwhl `injured_reserve` dataset: stints on long-term injured reserve.

Thin numbered entry over ``pwhl_data_build.season`` restricted to the ``injured_reserve``
family (``--families injured_reserve`` injected; remaining args forward verbatim). Built by
``pwhl_data_build.roster_moves`` from the league site's pages that pwhl-raw stage 04 saves, not from
games. Needs the rosters of stage 15 in the output tree. Publish is the final numbered stage.

Usage::

    python -m pwhl_data_18_injured_reserve_creation -s 2027
    scripts/pwhl_data.sh 18
"""
from __future__ import annotations

import sys


def main(argv: list[str] | None = None) -> int:
    from pwhl_data_build.season import main as _main

    argv = list(argv) if argv is not None else sys.argv[1:]
    return _main([*argv, "--families", "injured_reserve"])


if __name__ == "__main__":
    raise SystemExit(main())
