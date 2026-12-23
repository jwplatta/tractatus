"""Fetch historical candles from IBKR and append to Iceberg."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
from ib_async import Contract, Index, Stock
from pyiceberg.table import Table as IcebergTable

from tractatus.catalog.config import CatalogConfig
from tractatus.catalog.normalize import normalize_table
from tractatus.catalog.publisher import Publisher
from tractatus.catalog.schemas import TABLE_DEFS, ensure_table
from tractatus.ibkr.config import IbkrConfig
from tractatus.ibkr.connection import IbkrConnection

logger = logging.getLogger("tractatus.ibkr")

# IBKR bar size settings and max duration per request.
FREQ_MAP: dict[str, tuple[str, timedelta]] = {
    "1min": ("1 min", timedelta(days=1)),
    "5min": ("5 mins", timedelta(weeks=1)),
    "1h": ("1 hour", timedelta(days=28)),
    "daily": ("1 day", timedelta(days=365)),
}

# IBKR duration strings matching the timedelta chunks above.
_DURATION_STRINGS: dict[str, str] = {
    "1min": "1 D",
    "5min": "1 W",
    "1h": "1 M",
    "daily": "1 Y",
}

# Brief pause between requests; actual pacing is enforced by retry on error 162.
_REQUEST_DELAY = 0.5

# Symbols that must use Index contracts instead of Stock.
_INDEX_SYMBOLS: dict[str, str] = {
    "SPX": "CBOE",
    "VIX": "CBOE",
    "VIX9D": "CBOE",
    "VIX1D": "CBOE",
    "XSP": "CBOE",
    "DJX": "CBOE",
    "NDX": "NASDAQ",
    "RUT": "RUSSELL",
    "COR1M": "CBOE",
}


def _build_contract(symbol: str) -> Contract:
    """Build the appropriate IBKR contract for a symbol."""
    exchange = _INDEX_SYMBOLS.get(symbol.upper())
    if exchange:
        return Index(symbol.upper(), exchange, "USD")
    return Stock(symbol, "SMART", "USD")


@dataclass
class FetchResult:
    """Summary of a candle fetch operation."""

    rows_fetched: int = 0
    chunks_fetched: int = 0
    chunks_skipped: int = 0
    errors: int = 0


def chunk_date_range(start: date, end: date, freq: str) -> list[tuple[date, date]]:
    """Split a date range into IBKR-compatible chunks.

    Returns list of (chunk_start, chunk_end) inclusive date pairs.
    """
    if freq not in FREQ_MAP:
        raise ValueError(f"Unsupported frequency: {freq!r}. Use one of {sorted(FREQ_MAP)}")
    _, max_span = FREQ_MAP[freq]
    chunks: list[tuple[date, date]] = []
    cursor = start
    while cursor <= end:
        chunk_end = min(cursor + max_span - timedelta(days=1), end)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return chunks


def _bars_to_arrow(bars: list, symbol: str) -> pa.Table | None:
    """Convert ib_async BarData list to an Arrow table."""
    if not bars:
        return None
    datetimes: list[str] = []
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
    volumes: list[int] = []
    for bar in bars:
        dt = bar.date
        if isinstance(dt, datetime):
            datetimes.append(dt.strftime("%Y-%m-%dT%H:%M:%SZ"))
        else:
            # Daily bars return date objects
            datetimes.append(f"{dt}T00:00:00Z")
        opens.append(float(bar.open))
        highs.append(float(bar.high))
        lows.append(float(bar.low))
        closes.append(float(bar.close))
        volumes.append(int(bar.volume))
    return pa.table(
        {
            "datetime": datetimes,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": pa.array(volumes, type=pa.int64()),
        }
    )


def _existing_timestamps(
    iceberg_table: IcebergTable,
    symbol: str,
    interval: str,
    provider: str,
    chunk_start: date,
    chunk_end: date,
) -> pa.Array:
    """Return existing UTC timestamps in Iceberg for this (provider, symbol, interval) chunk."""
    start_ts = datetime(chunk_start.year, chunk_start.month, chunk_start.day, tzinfo=UTC)
    end_exclusive_ts = datetime(
        chunk_end.year, chunk_end.month, chunk_end.day, tzinfo=UTC
    ) + timedelta(days=1)
    arrow = iceberg_table.scan(
        row_filter=(
            f"symbol == '{symbol}' and interval == '{interval}' "
            f"and provider == '{provider}' "
            f"and datetime >= '{start_ts.isoformat()}' "
            f"and datetime < '{end_exclusive_ts.isoformat()}'"
        ),
        selected_fields=("datetime",),
    ).to_arrow()
    return arrow.column("datetime").combine_chunks()


def _chunk_fully_covered(
    existing_timestamps: pa.Array,
    chunk_start: date,
    chunk_end: date,
) -> bool:
    """Return True if existing data already covers from chunk_start through chunk_end."""
    if len(existing_timestamps) == 0:
        return False
    if chunk_start == chunk_end:
        return True
    min_max = pc.min_max(existing_timestamps).as_py()
    min_dt: datetime | None = min_max.get("min")
    max_dt: datetime | None = min_max.get("max")
    if min_dt is None or max_dt is None:
        return False
    # Allow small weekend/holiday padding (up to 4 days) only when single-day isn't possible,
    # or exact date coverage so partial forward ranges (e.g. up to Nov 27 vs Dec 4) still fetch.
    return min_dt.date() <= chunk_start and max_dt.date() >= chunk_end


def _filter_and_deduplicate_chunk(
    table: pa.Table,
    chunk_start: date,
    chunk_end: date,
    existing_timestamps: pa.Array | None = None,
) -> pa.Table:
    """Clamp rows to [chunk_start, chunk_end], deduplicate by datetime, and drop existing rows."""
    if len(table) == 0:
        return table

    dt_col = table.column("datetime")
    start_ts = datetime(chunk_start.year, chunk_start.month, chunk_start.day, tzinfo=UTC)
    end_exclusive_ts = datetime(
        chunk_end.year, chunk_end.month, chunk_end.day, tzinfo=UTC
    ) + timedelta(days=1)

    start_scalar = pa.scalar(start_ts, type=dt_col.type)
    end_scalar = pa.scalar(end_exclusive_ts, type=dt_col.type)
    in_bounds = pc.and_(
        pc.greater_equal(dt_col, start_scalar),
        pc.less(dt_col, end_scalar),
    )
    filtered = table.filter(in_bounds)
    if len(filtered) == 0:
        return filtered

    # Deduplicate by datetime within the chunk (preserving first occurrence after sort)
    seen: set[object] = set()
    keep_indices: list[int] = []
    for idx, val in enumerate(filtered.column("datetime").to_pylist()):
        if val not in seen:
            seen.add(val)
            keep_indices.append(idx)
    if len(keep_indices) < len(filtered):
        filtered = filtered.take(keep_indices)

    if existing_timestamps is not None and len(existing_timestamps) > 0:
        is_existing = pc.is_in(filtered.column("datetime"), value_set=existing_timestamps)
        filtered = filtered.filter(pc.invert(is_existing))

    return filtered


async def _fetch_chunk(
    conn: IbkrConnection,
    contract: Contract,
    chunk_end: date,
    freq: str,
) -> list:
    """Fetch one chunk of historical bars with pacing retry."""
    bar_size, _ = FREQ_MAP[freq]
    duration_str = _DURATION_STRINGS[freq]
    end_dt = f"{chunk_end.strftime('%Y%m%d')} 23:59:59 UTC"
    max_retries = 3
    for attempt in range(1, max_retries + 1):
        try:
            bars = await conn.ib.reqHistoricalDataAsync(
                contract,
                endDateTime=end_dt,
                durationStr=duration_str,
                barSizeSetting=bar_size,
                whatToShow="TRADES",
                useRTH=False,
                formatDate=2,
            )
            return bars or []
        except Exception as exc:
            err_str = str(exc)
            if "pacing" in err_str.lower() or "162" in err_str:
                logger.warning("Pacing violation on attempt %d, waiting 60s", attempt)
                await asyncio.sleep(60)
            else:
                raise
    logger.error("Failed to fetch chunk ending %s after %d retries", chunk_end, max_retries)
    return []


async def fetch_candles(
    symbol: str,
    freq: str,
    start_date: date,
    end_date: date,
    ibkr_config: IbkrConfig,
    catalog_config: CatalogConfig,
    verbose: bool = False,
) -> FetchResult:
    """Fetch historical candles from IBKR and append directly to Iceberg."""
    result = FetchResult()
    table_name = "candles"
    table_def = TABLE_DEFS[table_name]
    provider = ibkr_config.provider

    # Build Iceberg catalog and ensure table exists.
    publisher = Publisher(catalog_config, verbose=verbose)
    try:
        catalog = publisher._iceberg_catalog()
    finally:
        publisher.close()

    database = catalog_config.database
    iceberg_table = ensure_table(catalog, database, table_name)

    chunks = chunk_date_range(start_date, end_date, freq)
    if verbose:
        logger.info(
            "Fetching %s %s candles for %s (%d chunks)", freq, symbol, provider, len(chunks)
        )

    async with IbkrConnection(ibkr_config) as conn:
        # Validate contract before fetching.
        contract = _build_contract(symbol)
        qualified = await conn.ib.qualifyContractsAsync(contract)
        if not qualified or qualified[0] is None:
            raise ValueError(f"Could not qualify contract for symbol {symbol!r}")
        contract = qualified[0]  # type: ignore[assignment]

        for chunk_start, chunk_end in chunks:
            existing_ts = _existing_timestamps(
                iceberg_table, symbol, freq, provider, chunk_start, chunk_end
            )
            if _chunk_fully_covered(existing_ts, chunk_start, chunk_end):
                if verbose:
                    logger.info("Skipping %s to %s (already exists)", chunk_start, chunk_end)
                result.chunks_skipped += 1
                continue

            try:
                bars = await _fetch_chunk(conn, contract, chunk_end, freq)
            except Exception:
                logger.exception("Error fetching chunk %s to %s", chunk_start, chunk_end)
                result.errors += 1
                continue

            arrow = _bars_to_arrow(bars, symbol)
            if arrow is None or len(arrow) == 0:
                if verbose:
                    logger.info("No data for %s to %s", chunk_start, chunk_end)
                continue

            normalized, diagnostics = normalize_table(
                arrow, table_name, symbol=symbol, interval=freq, provider=provider
            )
            if verbose:
                for d in diagnostics:
                    logger.info("  %s", d)

            sorted_table = normalized
            if table_def.sort_keys:
                indices = pc.sort_indices(
                    normalized, sort_keys=[(k, "ascending") for k in table_def.sort_keys]
                )
                sorted_table = normalized.take(indices)

            deduped = _filter_and_deduplicate_chunk(
                sorted_table,
                chunk_start=chunk_start,
                chunk_end=chunk_end,
                existing_timestamps=existing_ts,
            )
            if len(deduped) == 0:
                if verbose:
                    logger.info(
                        "Skipping %s to %s (all fetched rows already exist)",
                        chunk_start,
                        chunk_end,
                    )
                result.chunks_skipped += 1
                await asyncio.sleep(_REQUEST_DELAY)
                continue

            iceberg_table.append(deduped)
            result.rows_fetched += len(deduped)
            result.chunks_fetched += 1

            if verbose:
                logger.info("Appended %d rows for %s to %s", len(deduped), chunk_start, chunk_end)

            # Respect IBKR pacing.
            await asyncio.sleep(_REQUEST_DELAY)

    return result
