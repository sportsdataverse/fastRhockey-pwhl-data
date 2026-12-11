"""Stage 16 — pwhl `schedules` dataset: season schedule with dataset flags + the cross-season master (R STEP 5).

Thin numbered entry over ``pwhl_data_build.season`` restricted to the ``schedules``
family (``--families schedules`` injected; remaining args forward verbatim). A derived
family: built from the compiled season (config DERIVED), not a final.json block.
Publish is the final numbered stage.

Usage::

    python -m pwhl_data_16_schedules_creation -s 2027
    scripts/pwhl_data.sh 16
"""
from __future__ import annotations

import sys


def main(argv: list[str] | None = None) -> int:
    from pwhl_data_build.season import main as _main

    argv = list(argv) if argv is not None else sys.argv[1:]
    return _main([*argv, "--families", "schedules"])


if __name__ == "__main__":
    raise SystemExit(main())
