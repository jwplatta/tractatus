"""Fetch historical 30-day ATM-forward implied volatility from IBKR into Iceberg.

Queries TWS / IB Gateway with ``whatToShow="OPTION_IMPLIED_VOLATILITY"`` on the
underlying contract (Index for SPX/NDX/RUT/DJX/XSP, Stock on SMART otherwise).

NOTE on units & fields:
- IBKR returns annualized implied volatility as a raw decimal (e.g. ``0.1315`` =
  13.15% annualized IV), which is stored unmodified in ``tractatus.implied_volatility``.
  Multiply by ``100.0`` when comparing against percentage-point series such as
  ``options.volatility``, ``VIX`` candles, or ``tractatus.calc.vol.realized_vol()``.
- IBKR returns real ``open``, ``high``, ``low``, and ``close`` IV values per bar;
  ``volume`` (dummy ``1.0``), ``average`` (duplicate of ``high``), and ``barCount``
  (dummy ``0``) carry no information on volatility bars and are omitted.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from ib_async import Contract

from tractatus.catalog.config import CatalogConfig
from tractatus.catalog.normalize import normalize_table
from tractatus.catalog.publisher import Publisher
from tractatus.catalog.schemas import TABLE_DEFS, ensure_table
from tractatus.ibkr.config import IbkrConfig
from tractatus.ibkr.connection import IbkrConnection
from tractatus.ibkr.fetch_candles import (
    _DURATION_STRINGS,
    _REQUEST_DELAY,
    FREQ_MAP,
    FetchResult,
    _build_contract,
    _chunk_fully_covered,
    _existing_timestamps,
    _filter_and_deduplicate_chunk,
    chunk_date_range,
)

logger = logging.getLogger("tractatus.ibkr")

_WHAT_TO_SHOW = "OPTION_IMPLIED_VOLATILITY"


def _iv_bars_to_arrow(bars: list[Any]) -> pa.Table | None:
    """Convert ib_async BarData list to an Arrow table of raw decimal OHLC IV bars."""
    if not bars:
        return None
    datetimes: list[str] = []
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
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
    return pa.table(
        {
            "datetime": datetimes,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
        }
    )


def _clamp_start_to_head_timestamp(start_date: date, head_ts: object) -> date:
    """Advance *start_date* to *head_ts*'s calendar date when IBKR history starts later."""
    head_date: date | None = None
    if isinstance(head_ts, datetime):
        head_date = head_ts.date()
    elif isinstance(head_ts, date):
        head_date = head_ts
    if head_date is not None and head_date > start_date:
        return head_date
    return start_date


async def _fetch_head_timestamp(conn: IbkrConnection, contract: Contract) -> object:
    """Query IBKR for the earliest available OPTION_IMPLIED_VOLATILITY timestamp."""
    try:
        return await conn.ib.reqHeadTimeStampAsync(
            contract,
            whatToShow=_WHAT_TO_SHOW,
            useRTH=True,
            formatDate=2,
        )
    except Exception:
        logger.warning(
            "Could not query headTimestamp for %s; proceeding with requested start_date",
            contract.symbol,
        )
        return None


async def _fetch_iv_chunk(
    conn: IbkrConnection,
    contract: Contract,
    chunk_end: date,
    freq: str,
) -> list[Any]:
    """Fetch one chunk of historical OPTION_IMPLIED_VOLATILITY bars with pacing retry."""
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
                whatToShow=_WHAT_TO_SHOW,
                useRTH=True,
                formatDate=2,
            )
            return list(bars) if bars else []
        except Exception as exc:
            err_str = str(exc)
            if "pacing" in err_str.lower() or "162" in err_str:
                logger.warning("Pacing violation on attempt %d, waiting 60s", attempt)
                await asyncio.sleep(60)
            else:
                raise
    logger.error("Failed to fetch IV chunk ending %s after %d retries", chunk_end, max_retries)
    return []


async def fetch_iv(
    symbol: str,
    freq: str,
    start_date: date,
    end_date: date,
    ibkr_config: IbkrConfig,
    catalog_config: CatalogConfig,
    verbose: bool = False,
) -> FetchResult:
    """Fetch historical 30-day ATM-forward IV from IBKR and append directly to Iceberg."""
    symbol = symbol.upper()
    result = FetchResult()
    table_name = "implied_volatility"
    table_def = TABLE_DEFS[table_name]
    provider = ibkr_config.provider

    publisher = Publisher(catalog_config, verbose=verbose)
    try:
        catalog = publisher._iceberg_catalog()
    finally:
        publisher.close()

    database = catalog_config.database
    iceberg_table = ensure_table(catalog, database, table_name)

    async with IbkrConnection(ibkr_config) as conn:
        contract = _build_contract(symbol)
        qualified = await conn.ib.qualifyContractsAsync(contract)
        if not qualified or not isinstance(qualified[0], Contract):
            raise ValueError(f"Could not qualify contract for symbol {symbol!r}")
        contract = qualified[0]

        head_ts = await _fetch_head_timestamp(conn, contract)
        effective_start = _clamp_start_to_head_timestamp(start_date, head_ts)
        if effective_start > start_date and verbose:
            logger.info(
                "Clamped start_date from %s to IBKR headTimestamp %s for %s",
                start_date,
                effective_start,
                symbol,
            )
        if effective_start > end_date:
            if verbose:
                logger.info(
                    "No IV history for %s on or before %s (earliest available: %s)",
                    symbol,
                    end_date,
                    effective_start,
                )
            return result

        chunks = chunk_date_range(effective_start, end_date, freq)
        if verbose:
            logger.info(
                "Fetching %s %s implied volatility for %s (%d chunks)",
                freq,
                symbol,
                provider,
                len(chunks),
            )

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
                bars = await _fetch_iv_chunk(conn, contract, chunk_end, freq)
            except Exception:
                logger.exception("Error fetching IV chunk %s to %s", chunk_start, chunk_end)
                result.errors += 1
                continue

            arrow = _iv_bars_to_arrow(bars)
            if arrow is None or len(arrow) == 0:
                if verbose:
                    logger.info("No IV data for %s to %s", chunk_start, chunk_end)
                await asyncio.sleep(_REQUEST_DELAY)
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
                logger.info(
                    "Appended %d IV rows for %s to %s", len(deduped), chunk_start, chunk_end
                )

            await asyncio.sleep(_REQUEST_DELAY)

    return result
