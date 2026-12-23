"""Implied volatility bar normalization.

Injects ``symbol``, ``interval``, and ``provider`` columns and casts the
``datetime`` string column to a UTC ``timestamptz``.

NOTE on units: ``open``, ``high``, ``low``, and ``close`` are preserved as raw
annualized decimals (e.g. ``0.1315`` = 13.15% annualized IV from IBKR's
``OPTION_IMPLIED_VOLATILITY`` feed) without rescaling to percentage points.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc

from tractatus.catalog.normalize.common import (
    align_to_schema,
    get_canonical,
    set_literal_column,
    validate_input_schema,
)
from tractatus.catalog.schemas.implied_volatility import IMPLIED_VOLATILITY_TABLE

_COLUMNS, _TYPES = get_canonical(IMPLIED_VOLATILITY_TABLE.schema)

_EXPECTED_INPUT: dict[str, pa.DataType] = {
    "datetime": pa.string(),
    "open": pa.float64(),
    "high": pa.float64(),
    "low": pa.float64(),
    "close": pa.float64(),
}


def normalize_implied_volatility(
    table: pa.Table,
    symbol: str | None = None,
    interval: str | None = None,
    provider: str | None = None,
) -> tuple[pa.Table, list[str]]:
    """Normalize an implied_volatility Arrow table to the canonical schema."""
    diagnostics: list[str] = []
    n_rows = len(table)

    table, val_diags = validate_input_schema(table, _EXPECTED_INPUT)
    diagnostics.extend(val_diags)

    if symbol is not None and "symbol" not in table.column_names:
        table = table.append_column("symbol", pa.array([symbol] * n_rows, type=_TYPES["symbol"]))
        diagnostics.append(f"Injected symbol={symbol}")

    if interval is not None and "interval" not in table.column_names:
        table = table.append_column(
            "interval", pa.array([interval] * n_rows, type=_TYPES["interval"])
        )
        diagnostics.append(f"Injected interval={interval}")

    if "datetime" in table.column_names:
        col = table.column("datetime")
        if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
            casted = pc.assume_timezone(
                pc.strptime(col, format="%Y-%m-%dT%H:%M:%SZ", unit="us"),
                timezone="UTC",
            )
            table = table.set_column(table.column_names.index("datetime"), "datetime", casted)
            diagnostics.append("Cast datetime from string to timestamptz")
        elif pa.types.is_timestamp(col.type) and col.type.tz is None:
            casted = pc.assume_timezone(col.cast(pa.timestamp("us")), timezone="UTC")
            table = table.set_column(table.column_names.index("datetime"), "datetime", casted)
            diagnostics.append("Added UTC timezone to naive timestamp")

    table, align_diags = align_to_schema(table, _COLUMNS, _TYPES)
    diagnostics.extend(align_diags)

    table = set_literal_column(table, "provider", provider)

    return table, diagnostics
