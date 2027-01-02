"""Stage 17 — pwhl `transactions` dataset: signings, trades and expansion picks.

Thin numbered entry over ``pwhl_data_build.season`` restricted to the ``transactions``
family (``--families transactions`` injected; remaining args forward verbatim). Built by
``pwhl_data_build.roster_moves`` from the league site's pages that pwhl-raw stage 04 saves, not from
games. Needs the rosters of stage 15 in the output tree. Publish is the final numbered stage.

Usage::

    python -m pwhl_data_17_transactions_creation -s 2027
    scripts/pwhl_data.sh 17
"""
from __future__ import annotations

import sys


def main(argv: list[str] | None = None) -> int:
    from pwhl_data_build.season import main as _main

    argv = list(argv) if argv is not None else sys.argv[1:]
    return _main([*argv, "--families", "transactions"])


if __name__ == "__main__":
    raise SystemExit(main())
