"""Iceberg schema definition for the implied_volatility table.

Stores historical 30-day constant-maturity ATM-forward implied volatility bars
(e.g. IBKR ``OPTION_IMPLIED_VOLATILITY``).

NOTE on units: ``open``, ``high``, ``low``, and ``close`` are stored as raw
annualized decimals as returned by IBKR (e.g. ``0.1315`` = 13.15% annualized IV).
By contrast, ``options.volatility``, ``VIX`` candles, and
``tractatus.calc.vol.realized_vol()`` use percentage points (``13.15``) —
multiply these columns by ``100.0`` when comparing against percentage-point series.
"""

from __future__ import annotations

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DoubleType,
    NestedField,
    StringType,
    TimestamptzType,
)

from tractatus.catalog.schemas._types import TableDef

IMPLIED_VOLATILITY_TABLE = TableDef(
    name="implied_volatility",
    schema=Schema(
        NestedField(field_id=1, name="symbol", field_type=StringType(), required=False),
        NestedField(field_id=2, name="interval", field_type=StringType(), required=False),
        NestedField(field_id=3, name="datetime", field_type=TimestamptzType(), required=False),
        NestedField(
            field_id=4,
            name="open",
            field_type=DoubleType(),
            required=False,
            doc="Opening 30-day ATM-forward IV as annualized decimal (e.g. 0.1315 = 13.15%).",
        ),
        NestedField(
            field_id=5,
            name="high",
            field_type=DoubleType(),
            required=False,
            doc="High 30-day ATM-forward IV as annualized decimal (e.g. 0.1315 = 13.15%).",
        ),
        NestedField(
            field_id=6,
            name="low",
            field_type=DoubleType(),
            required=False,
            doc="Low 30-day ATM-forward IV as annualized decimal (e.g. 0.1315 = 13.15%).",
        ),
        NestedField(
            field_id=7,
            name="close",
            field_type=DoubleType(),
            required=False,
            doc="Closing 30-day ATM-forward IV as annualized decimal (e.g. 0.1315 = 13.15%).",
        ),
        NestedField(field_id=8, name="provider", field_type=StringType(), required=False),
    ),
    partition_spec=PartitionSpec(
        PartitionField(
            source_id=2,
            field_id=1000,
            transform=IdentityTransform(),
            name="interval_id",
        )
    ),
    sort_keys=["provider", "symbol", "datetime"],
    properties={
        "write.parquet.compression-codec": "zstd",
        "write.parquet.compression-level": "3",
        "write.parquet.row-group-limit": "50000",
    },
)
