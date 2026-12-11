"""Dataset IO — write the three released formats for one dataset/season.

Every released dataset ships **parquet + rds + csv**:

* ``parquet`` — canonical cross-engine format (the parity bar).
* ``rds``     — what ``fastRhockey::load_pwhl_*()`` reads. Written natively via
  :func:`sportsdataverse._rds.write_rds`; no R round-trip.
* ``csv``     — plain text (never ``.csv.gz``).

All three are **release artifacts**: they ship to the ``pwhl_*`` tags on
``sportsdataverse-data`` and are not committed to this repo.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
from sportsdataverse._rds import write_rds

from pwhl_data_build.config import TYPES

# The stamp ``fastRhockey:::make_fastRhockey_data()`` applies (fastRhockey/R/utils.R:364).
#
# R's own producer writes a bare ``saveRDS(df, compress = "xz")``, so the released files
# carry none of this — and ``rbindlist_with_attrs()`` (utils.R:400) reads
# fastRhockey_timestamp / fastRhockey_type off the last season's file to re-attach after
# the bind, so every load_pwhl_*() call currently gets NULL for both and prints a blank
# header. Stamping here populates them for the first time.
RDS_CLASS: tuple[str, ...] = (
    "fastRhockey_data",
    "tbl_df",
    "tbl",
    "data.table",
    "data.frame",
)


def is_id_col(name: str) -> bool:
    """The id columns cast at every release write: ``id`` and every ``*_id``."""
    return name == "id" or name.endswith("_id")


def cast_ids_int64(df: pl.DataFrame) -> pl.DataFrame:
    """Cast every id column to Int64, whether the final JSON held ``"1"`` or ``1``.

    Strict: whitespace is stripped, ``""`` and NaN become null, a whole-number float is accepted, and
    anything else (``"12a"``, ``1.5``) raises ``ValueError`` naming the column. Nulls stay null, so the
    rds gets R integer with NA.
    """
    out = {}
    for c in (c for c in df.columns if is_id_col(c)):
        s = df[c]
        if s.dtype == pl.String:
            s = s.str.strip_chars()
            s = pl.select(pl.when(s == "").then(None).otherwise(s)).to_series().alias(c)
        elif s.dtype.is_float():
            s = s.fill_nan(None)
            if (s.drop_nulls() % 1 != 0).any():
                raise ValueError(f"id column {c!r} has non-integer values: {s.filter(s % 1 != 0).head(5).to_list()}")
        elif not (s.dtype.is_integer() or s.dtype == pl.Null):
            raise ValueError(f"id column {c!r} has unsupported dtype {s.dtype}")
        try:
            out[c] = s.cast(pl.Int64, strict=True)
        except pl.exceptions.InvalidOperationError as exc:
            bad = s.filter(s.cast(pl.Int64, strict=False).is_null() & s.is_not_null()).head(5).to_list()
            raise ValueError(f"id column {c!r} has non-integer values: {bad}") from exc
    return df.with_columns(**out) if out else df


def flatten_nested(df: pl.DataFrame) -> pl.DataFrame:
    """JSON-encode struct/list columns so every serializer shares one schema.

    Mirrors R's ``.flatten_struct_cols`` (arrow can't write nested data.frame
    columns). Applied to all three formats so parquet/rds/csv agree.
    """
    nested = [
        c
        for c, dt in zip(df.columns, df.dtypes)
        if isinstance(dt, (pl.Struct, pl.List))
    ]
    if not nested:
        return df
    return df.with_columns(
        [
            pl.col(c)
            .map_elements(
                lambda v: None if v is None else json.dumps(v, default=str),
                return_dtype=pl.String,
            )
            .alias(c)
            for c in nested
        ]
    )


def write_dataset(
    df: pl.DataFrame,
    out_dir: Path,
    key: str,
    prefix: str,
    season_year: int,
    data_type: str | None = None,
    timestamp: datetime | None = None,
    stem: str | None = None,
) -> dict[str, Path]:
    """Write ``{out_dir}/{key}/{parquet,rds,csv}/{prefix}_{season}.*``.

    ``data_type`` is stamped as the rds's ``fastRhockey_type`` (R's
    ``make_fastRhockey_data(df, type, timestamp)``); it defaults to the key's
    registry description. ``timestamp`` defaults to now (R passes ``Sys.time()``)
    and is injectable so tests can assert a fixed value. ``stem`` replaces
    ``{prefix}_{season}`` for a file with no season in its name (the schedule master).
    """
    flat = cast_ids_int64(flatten_nested(df))
    stem = stem or f"{prefix}_{season_year}"
    paths: dict[str, Path] = {}
    for sub in ("parquet", "rds", "csv"):
        (out_dir / key / sub).mkdir(parents=True, exist_ok=True)

    paths["parquet"] = out_dir / key / "parquet" / f"{stem}.parquet"
    paths["rds"] = out_dir / key / "rds" / f"{stem}.rds"
    paths["csv"] = out_dir / key / "csv" / f"{stem}.csv"

    flat.write_parquet(paths["parquet"], compression="gzip")
    write_rds(
        flat,
        paths["rds"],
        cls=RDS_CLASS,
        attributes={
            "fastRhockey_timestamp": timestamp or datetime.now(timezone.utc),
            "fastRhockey_type": data_type or TYPES.get(key, key),
        },
    )
    flat.write_csv(paths["csv"])
    return paths
