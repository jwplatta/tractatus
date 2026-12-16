"""Tests for IBKR candle fetching — chunking logic and bar conversion."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pytest

from tractatus.catalog.normalize import normalize_table
from tractatus.ibkr.fetch_candles import (
    _bars_to_arrow,
    _chunk_fully_covered,
    _filter_and_deduplicate_chunk,
    chunk_date_range,
)


class TestChunkDateRange:
    def test_daily_single_year(self):
        chunks = chunk_date_range(date(2025, 1, 1), date(2025, 12, 31), "daily")
        assert len(chunks) == 1
        assert chunks[0] == (date(2025, 1, 1), date(2025, 12, 31))

    def test_daily_multi_year(self):
        chunks = chunk_date_range(date(2024, 1, 1), date(2025, 12, 31), "daily")
        # 365-day chunks don't align perfectly with calendar years
        assert len(chunks) >= 2
        assert chunks[0][0] == date(2024, 1, 1)
        assert chunks[-1][1] == date(2025, 12, 31)
        # Chunks are contiguous
        for i in range(1, len(chunks)):
            assert chunks[i][0] == chunks[i - 1][1] + timedelta(days=1)

    def test_1min_one_day_per_chunk(self):
        chunks = chunk_date_range(date(2025, 6, 1), date(2025, 6, 5), "1min")
        assert len(chunks) == 5
        for start, end in chunks:
            assert start == end

    def test_5min_weekly_chunks(self):
        chunks = chunk_date_range(date(2025, 1, 1), date(2025, 1, 21), "5min")
        assert len(chunks) == 3
        assert chunks[0] == (date(2025, 1, 1), date(2025, 1, 7))
        assert chunks[1] == (date(2025, 1, 8), date(2025, 1, 14))
        assert chunks[2] == (date(2025, 1, 15), date(2025, 1, 21))

    def test_single_day(self):
        chunks = chunk_date_range(date(2025, 3, 1), date(2025, 3, 1), "1min")
        assert chunks == [(date(2025, 3, 1), date(2025, 3, 1))]

    def test_invalid_freq(self):
        with pytest.raises(ValueError, match="Unsupported frequency"):
            chunk_date_range(date(2025, 1, 1), date(2025, 1, 1), "2min")


class _FakeBar:
    """Mimics ib_async BarData."""

    def __init__(self, dt, o, h, low, c, v):
        self.date = dt
        self.open = o
        self.high = h
        self.low = low
        self.close = c
        self.volume = v


class TestBarsToArrow:
    def test_intraday_bars(self):
        bars = [
            _FakeBar(datetime(2025, 6, 1, 14, 30, tzinfo=UTC), 100.0, 101.0, 99.0, 100.5, 1000),
            _FakeBar(datetime(2025, 6, 1, 14, 31, tzinfo=UTC), 100.5, 102.0, 100.0, 101.5, 1500),
        ]
        table = _bars_to_arrow(bars, "AAPL")
        assert table is not None
        assert len(table) == 2
        assert set(table.column_names) == {"datetime", "open", "high", "low", "close", "volume"}
        assert table.column("open")[0].as_py() == 100.0
        assert table.column("volume")[1].as_py() == 1500

    def test_daily_bars(self):
        bars = [
            _FakeBar(date(2025, 6, 1), 100.0, 101.0, 99.0, 100.5, 5000),
        ]
        table = _bars_to_arrow(bars, "AAPL")
        assert table is not None
        assert table.column("datetime")[0].as_py() == "2025-06-01T00:00:00Z"

    def test_empty_bars(self):
        assert _bars_to_arrow([], "AAPL") is None


class TestNormalizeIntegration:
    """Verify that bars → Arrow → normalize_candles produces valid output."""

    def test_round_trip(self):
        bars = [
            _FakeBar(datetime(2025, 6, 1, 14, 30, tzinfo=UTC), 100.0, 101.0, 99.0, 100.5, 1000),
        ]
        arrow = _bars_to_arrow(bars, "AAPL")
        result, diagnostics = normalize_table(
            arrow, "candles", symbol="AAPL", interval="1min", provider="ibkr-paper"
        )
        assert len(result) == 1
        assert result.column("symbol")[0].as_py() == "AAPL"
        assert result.column("interval")[0].as_py() == "1min"
        assert result.column("provider")[0].as_py() == "ibkr-paper"
        # datetime should be timestamptz
        dt_val = result.column("datetime")[0].as_py()
        assert dt_val.tzinfo is not None


class TestChunkDeduplication:
    """Verify clamping to chunk boundaries, within-chunk dedup, and existing-row filtering."""

    def _normalized_daily(self, dates: list[date]) -> pa.Table:
        bars = [_FakeBar(d, 100.0, 101.0, 99.0, 100.5, 1000) for d in dates]
        arrow = _bars_to_arrow(bars, "SPX")
        assert arrow is not None
        normalized, _ = normalize_table(
            arrow, "candles", symbol="SPX", interval="daily", provider="ibkr-paper"
        )
        return normalized

    def _normalized_intraday(self, dts: list[datetime]) -> pa.Table:
        bars = [_FakeBar(dt, 100.0, 101.0, 99.0, 100.5, 1000) for dt in dts]
        arrow = _bars_to_arrow(bars, "SPX")
        assert arrow is not None
        normalized, _ = normalize_table(
            arrow, "candles", symbol="SPX", interval="1min", provider="ibkr-paper"
        )
        return normalized

    def test_clamps_bars_outside_chunk_bounds(self) -> None:
        # IBKR lookback from chunk_end (e.g. 2026-12-04 with '1 Y') returns bars starting in 2025,
        # even when chunk_start is 2026-01-01.
        table = self._normalized_daily(
            [date(2025, 12, 30), date(2025, 12, 31), date(2026, 1, 2), date(2026, 12, 4)]
        )
        filtered = _filter_and_deduplicate_chunk(
            table,
            chunk_start=date(2026, 1, 1),
            chunk_end=date(2026, 12, 4),
        )
        dts = [dt.date() for dt in filtered.column("datetime").to_pylist()]
        assert dts == [date(2026, 1, 2), date(2026, 12, 4)]

    def test_clamps_weekend_lookback_on_1min_chunk(self) -> None:
        # IBKR '1 D' request on Saturday 2023-01-14 returns Friday 2023-01-13 bars.
        table = self._normalized_intraday(
            [
                datetime(2023, 1, 13, 14, 30, tzinfo=UTC),
                datetime(2023, 1, 13, 20, 59, tzinfo=UTC),
            ]
        )
        filtered = _filter_and_deduplicate_chunk(
            table,
            chunk_start=date(2023, 1, 14),
            chunk_end=date(2023, 1, 14),
        )
        assert len(filtered) == 0

    def test_filters_existing_iceberg_timestamps_on_partial_overlap(self) -> None:
        table = self._normalized_daily(
            [date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1)]
        )
        existing = (
            self._normalized_daily([date(2026, 11, 25), date(2026, 11, 27)])
            .column("datetime")
            .combine_chunks()
        )

        filtered = _filter_and_deduplicate_chunk(
            table,
            chunk_start=date(2026, 1, 1),
            chunk_end=date(2026, 12, 4),
            existing_timestamps=existing,
        )
        dts = [dt.date() for dt in filtered.column("datetime").to_pylist()]
        assert dts == [date(2026, 11, 30), date(2026, 12, 1)]

    def test_deduplicates_duplicate_timestamps_within_chunk(self) -> None:
        table = self._normalized_daily([date(2026, 6, 1), date(2026, 6, 1), date(2026, 6, 2)])
        filtered = _filter_and_deduplicate_chunk(
            table,
            chunk_start=date(2026, 6, 1),
            chunk_end=date(2026, 6, 5),
        )
        dts = [dt.date() for dt in filtered.column("datetime").to_pylist()]
        assert dts == [date(2026, 6, 1), date(2026, 6, 2)]

    def test_chunk_fully_covered(self) -> None:
        existing = (
            self._normalized_daily([date(2026, 1, 1), date(2026, 11, 27)])
            .column("datetime")
            .combine_chunks()
        )
        # Partial forward range (chunk ends Dec 4, existing ends Nov 27) is NOT fully covered
        assert not _chunk_fully_covered(existing, date(2026, 1, 1), date(2026, 12, 4))
        # Range already spanning Jan 1..Nov 27 IS fully covered
        assert _chunk_fully_covered(existing, date(2026, 1, 1), date(2026, 11, 27))
        # Single-day chunk with existing bars is covered
        single_day = (
            self._normalized_intraday([datetime(2026, 6, 1, 14, 30, tzinfo=UTC)])
            .column("datetime")
            .combine_chunks()
        )
        assert _chunk_fully_covered(single_day, date(2026, 6, 1), date(2026, 6, 1))
