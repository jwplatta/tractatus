"""Tests for IBKR candle fetching — chunking logic and bar conversion."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pytest

from tractatus.ibkr.fetch_candles import FREQ_MAP, _bars_to_arrow, chunk_date_range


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

    def __init__(self, dt, o, h, l, c, v):
        self.date = dt
        self.open = o
        self.high = h
        self.low = l
        self.close = c
        self.volume = v


class TestBarsToArrow:
    def test_intraday_bars(self):
        bars = [
            _FakeBar(datetime(2025, 6, 1, 14, 30, tzinfo=timezone.utc), 100.0, 101.0, 99.0, 100.5, 1000),
            _FakeBar(datetime(2025, 6, 1, 14, 31, tzinfo=timezone.utc), 100.5, 102.0, 100.0, 101.5, 1500),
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
        from tractatus.catalog.normalize import normalize_table

        bars = [
            _FakeBar(datetime(2025, 6, 1, 14, 30, tzinfo=timezone.utc), 100.0, 101.0, 99.0, 100.5, 1000),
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
