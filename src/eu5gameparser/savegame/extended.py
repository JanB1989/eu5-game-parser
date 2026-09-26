"""The extended savegame tables (kept as empty tables; the engine does not extract them)."""

from __future__ import annotations

import polars as pl

EXTENDED_SAVEGAME_TABLES = (
    "countries",
    "population",
    "provinces",
    "cultures",
    "religions",
    "estates",
    "loans",
    "characters",
    "dynasties",
)


def empty_extended_tables() -> dict[str, pl.DataFrame]:
    return {name: pl.DataFrame() for name in EXTENDED_SAVEGAME_TABLES}
