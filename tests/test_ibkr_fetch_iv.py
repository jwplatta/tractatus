"""Tests for IBKR historical 30-day ATM-forward implied volatility fetching and schema."""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, date, datetime
from pathlib import Path
from types import TracebackType
from unittest.mock import patch

import pytest
from ib_async import Contract
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import assign_fresh_schema_ids
from typer.testing import CliRunner

from tractatus.catalog.config import CatalogConfig
from tractatus.catalog.normalize import normalize_table
from tractatus.catalog.publisher import Publisher
from tractatus.catalog.schemas import IMPLIED_VOLATILITY_TABLE, TABLE_DEFS
from tractatus.ibkr.config import IbkrConfig
from tractatus.ibkr.fetch_candles import _build_contract, _filter_and_deduplicate_chunk
from tractatus.ibkr.fetch_iv import (
    _clamp_start_to_head_timestamp,
    _iv_bars_to_arrow,
    fetch_iv,
)


class _FakeIvBar:
    """Mimics ib_async BarData for OPTION_IMPLIED_VOLATILITY."""

    def __init__(self, dt: date | datetime, o: float, h: float, low: float, c: float) -> None:
        self.date = dt
        self.open = o
        self.high = h
        self.low = low
        self.close = c
        # IBKR populates dummy placeholders on volatility bars — ensure they are ignored
        self.volume = 1.0
        self.average = h
        self.barCount = 0


class TestImpliedVolatilitySchema:
    def test_registered_in_table_defs(self) -> None:
        assert "implied_volatility" in TABLE_DEFS
        assert TABLE_DEFS["implied_volatility"] is IMPLIED_VOLATILITY_TABLE

    def test_field_ids_invariant_under_assign_fresh_schema_ids(self) -> None:
        schema = IMPLIED_VOLATILITY_TABLE.schema
        reassigned = assign_fresh_schema_ids(schema)
        actual = [(f.field_id, f.name, str(f.field_type)) for f in schema.fields]
        fresh = [(f.field_id, f.name, str(f.field_type)) for f in reassigned.fields]
        assert actual == fresh

    def test_ohlc_fields_document_decimal_units_and_omit_volume(self) -> None:
        names = [f.name for f in IMPLIED_VOLATILITY_TABLE.schema.fields]
        assert names == [
            "symbol",
            "interval",
            "datetime",
            "open",
            "high",
            "low",
            "close",
            "provider",
        ]
        for col in ("open", "high", "low", "close"):
            field = IMPLIED_VOLATILITY_TABLE.schema.find_field(col)
            assert field.doc is not None and "decimal" in field.doc

    def test_publisher_cache_key_and_grain_registered(self) -> None:
        assert "implied_volatility" in Publisher._TABLE_GRAIN
        key = Publisher._build_cache_key(
            "implied_volatility",
            {"provider": "ibkr-paper", "interval": "daily", "symbol": "SPX"},
        )
        assert key == "implied_volatility/ibkr-paper/daily/SPX.parquet"


class TestIvBarsToArrowAndNormalize:
    def test_preserves_raw_annualized_decimal_and_omits_volume(self) -> None:
        bars = [
            _FakeIvBar(date(2026, 12, 21), 0.138315, 0.139759, 0.129726, 0.131520),
            _FakeIvBar(date(2026, 12, 22), 0.136029, 0.140966, 0.131774, 0.133425),
        ]
        arrow = _iv_bars_to_arrow(bars)
        assert arrow is not None
        assert arrow.column_names == ["datetime", "open", "high", "low", "close"]
        assert arrow.column("close")[0].as_py() == pytest.approx(0.131520)

        normalized, _ = normalize_table(
            arrow, "implied_volatility", symbol="SPX", interval="daily", provider="ibkr-paper"
        )
        assert normalized.column_names == [
            "symbol",
            "interval",
            "datetime",
            "open",
            "high",
            "low",
            "close",
            "provider",
        ]
        assert normalized.column("symbol")[0].as_py() == "SPX"
        assert normalized.column("interval")[0].as_py() == "daily"
        assert normalized.column("provider")[0].as_py() == "ibkr-paper"
        assert normalized.column("close")[0].as_py() == pytest.approx(0.131520)
        assert normalized.column("datetime")[0].as_py() == datetime(2026, 12, 21, tzinfo=UTC)

    def test_intraday_bars_round_trip(self) -> None:
        bars = [
            _FakeIvBar(datetime(2026, 12, 21, 14, 30, tzinfo=UTC), 0.1380, 0.1395, 0.1370, 0.1385),
        ]
        arrow = _iv_bars_to_arrow(bars)
        assert arrow is not None
        normalized, _ = normalize_table(
            arrow, "implied_volatility", symbol="IBB", interval="1h", provider="ibkr-paper"
        )
        assert len(normalized) == 1
        assert normalized.column("datetime")[0].as_py() == datetime(
            2026, 12, 21, 14, 30, tzinfo=UTC
        )

    def test_empty_bars_returns_none(self) -> None:
        assert _iv_bars_to_arrow([]) is None

    def test_djx_builds_index_contract(self) -> None:
        c = _build_contract("DJX")
        assert c.secType == "IND"
        assert c.exchange == "CBOE"


class TestHeadTimestampClamping:
    def test_clamps_when_head_is_after_start_date(self) -> None:
        head = datetime(2024, 11, 19, 14, 30, tzinfo=UTC)
        assert _clamp_start_to_head_timestamp(date(2015, 1, 1), head) == date(2024, 11, 19)

    def test_keeps_start_date_when_head_is_earlier(self) -> None:
        head = datetime(2006, 1, 6, 14, 30, tzinfo=UTC)
        assert _clamp_start_to_head_timestamp(date(2015, 1, 1), head) == date(2015, 1, 1)

    def test_handles_none_or_empty_list_from_ibkr(self) -> None:
        assert _clamp_start_to_head_timestamp(date(2015, 1, 1), None) == date(2015, 1, 1)
        assert _clamp_start_to_head_timestamp(date(2015, 1, 1), []) == date(2015, 1, 1)


class TestFetchIvEndToEnd:
    def test_appends_clamps_and_skips_idempotently(self, tmp_path: Path) -> None:
        warehouse = tmp_path / "warehouse"
        warehouse.mkdir()
        sql_catalog = load_catalog(
            "local_test",
            type="sql",
            uri=f"sqlite:///{tmp_path / 'iceberg.db'}",
            warehouse=f"file://{warehouse}",
        )

        class _FakeIb:
            def __init__(self) -> None:
                self.hist_calls = 0

            async def qualifyContractsAsync(self, contract: Contract) -> list[Contract]:
                return [contract]

            async def reqHeadTimeStampAsync(self, *args: object, **kwargs: object) -> datetime:
                # Simulate ticker whose option IV history begins 2026-06-01
                return datetime(2026, 6, 1, 14, 30, tzinfo=UTC)

            async def reqHistoricalDataAsync(
                self, *args: object, **kwargs: object
            ) -> list[_FakeIvBar]:
                self.hist_calls += 1
                # Include an out-of-bounds bar (2026-05-29) and a duplicate bar to verify clamping + dedup
                return [
                    _FakeIvBar(date(2026, 5, 29), 0.21, 0.22, 0.20, 0.215),
                    _FakeIvBar(date(2026, 6, 1), 0.22, 0.23, 0.21, 0.225),
                    _FakeIvBar(date(2026, 6, 1), 0.22, 0.23, 0.21, 0.225),
                    _FakeIvBar(date(2026, 12, 21), 0.20, 0.225, 0.195, 0.2229),
                ]

        fake_ib = _FakeIb()

        class _FakeConn:
            def __init__(self, _cfg: IbkrConfig) -> None:
                self.ib = fake_ib

            async def __aenter__(self) -> _FakeConn:
                return self

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: TracebackType | None,
            ) -> None:
                return None

        ibkr_cfg = IbkrConfig(host="127.0.0.1", port=4002, client_id=1, provider="ibkr-paper")
        cat_cfg = CatalogConfig(
            catalog_type="sql",
            iceberg_warehouse=f"file://{warehouse}",
            database="tractatus",
            aws_region="us-east-1",
            aws_profile=None,
            data_root=tmp_path,
            database_url=str(tmp_path / "ledger.db"),
            s3_storage_class="STANDARD",
            iceberg_postgres_url=f"sqlite:///{tmp_path / 'iceberg.db'}",
            iceberg_minio_bucket="unused",
        )

        with (
            patch.object(Publisher, "_iceberg_catalog", return_value=sql_catalog),
            patch("tractatus.ibkr.fetch_iv.IbkrConnection", _FakeConn),
            patch("tractatus.ibkr.fetch_iv._REQUEST_DELAY", 0.0),
        ):
            # Request from 2015-01-01: headTimestamp clamps to 2026-06-01 -> single chunk!
            res1 = asyncio.run(
                fetch_iv(
                    symbol="ibb",
                    freq="daily",
                    start_date=date(2015, 1, 1),
                    end_date=date(2026, 12, 21),
                    ibkr_config=ibkr_cfg,
                    catalog_config=cat_cfg,
                    verbose=True,
                )
            )
            assert res1.chunks_fetched == 1
            assert res1.rows_fetched == 2
            assert res1.chunks_skipped == 0
            assert fake_ib.hist_calls == 1

            # Second identical run must be 100% idempotent (0 new rows, chunk skipped)
            res2 = asyncio.run(
                fetch_iv(
                    symbol="IBB",
                    freq="daily",
                    start_date=date(2015, 1, 1),
                    end_date=date(2026, 12, 21),
                    ibkr_config=ibkr_cfg,
                    catalog_config=cat_cfg,
                )
            )
            assert res2.chunks_fetched == 0
            assert res2.rows_fetched == 0
            assert res2.chunks_skipped == 1
            assert fake_ib.hist_calls == 1

        tbl = sql_catalog.load_table("tractatus.implied_volatility")
        df = tbl.scan().to_pandas()
        assert len(df) == 2
        assert list(df["symbol"].unique()) == ["IBB"]
        assert sorted(d.date() for d in df["datetime"]) == [date(2026, 6, 1), date(2026, 12, 21)]

    def test_chunk_dedup_works_on_implied_volatility_schema(self) -> None:
        bars = [
            _FakeIvBar(date(2025, 12, 31), 0.15, 0.16, 0.14, 0.155),
            _FakeIvBar(date(2026, 1, 2), 0.14, 0.15, 0.13, 0.145),
        ]
        arrow = _iv_bars_to_arrow(bars)
        assert arrow is not None
        norm, _ = normalize_table(
            arrow, "implied_volatility", symbol="SPX", interval="daily", provider="ibkr-paper"
        )
        clamped = _filter_and_deduplicate_chunk(norm, date(2026, 1, 1), date(2026, 12, 31))
        assert len(clamped) == 1
        assert clamped.column("datetime")[0].as_py().date() == date(2026, 1, 2)


class TestFetchIvCli:
    def test_rejects_invalid_frequency(self) -> None:
        with patch.dict(os.environ, os.environ.copy(), clear=True):
            from tractatus.cli import app  # noqa: PLC0415

            runner = CliRunner()
            res = runner.invoke(
                app,
                ["fetch", "iv", "--symbol", "IBB", "--freq", "2min", "--start-date", "2025-01-01"],
            )
            assert res.exit_code == 1
            assert "Invalid frequency" in res.output

    def test_rejects_invalid_date(self) -> None:
        with patch.dict(os.environ, os.environ.copy(), clear=True):
            from tractatus.cli import app  # noqa: PLC0415

            runner = CliRunner()
            res = runner.invoke(
                app,
                [
                    "fetch",
                    "iv",
                    "--symbol",
                    "IBB",
                    "--freq",
                    "daily",
                    "--start-date",
                    "not-a-date",
                ],
            )
            assert res.exit_code != 0
