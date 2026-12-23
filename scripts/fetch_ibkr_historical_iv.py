"""Fetch IBKR historical 30-day ATM-forward IV, historical RV, and streaming IV (tick 106).

IBKR computes 30-day constant-maturity ATM-forward implied volatility from two consecutive
monthly expirations by interpolating their variances. This script uses ib_async's clean
synchronous API (`IB`, `Index`, `Stock`, `util.df`) against TWS or IB Gateway:

1. Historical IV:  ib.reqHistoricalData(..., whatToShow="OPTION_IMPLIED_VOLATILITY")
2. Historical RV:  ib.reqHistoricalData(..., whatToShow="HISTORICAL_VOLATILITY")
3. Streaming IV:   ib.reqMktData(..., genericTickList="104,106") -> ticker.impliedVolatility

Note: IBKR returns annualized volatility as a decimal (e.g. 0.165 = 16.5% annualized IV;
multiply by 100 for VIX-comparable percentage points).

Usage:
    uv run python scripts/fetch_ibkr_historical_iv.py
    uv run python scripts/fetch_ibkr_historical_iv.py --symbols SPX SPY QQQ IWM GLD TLT NVDA
    uv run python scripts/fetch_ibkr_historical_iv.py --include-rv --include-stream
"""

from __future__ import annotations

import argparse

import pandas as pd
from dotenv import load_dotenv
from ib_async import IB, Contract, Index, Stock, util

from tractatus.ibkr.config import IbkrConfig

load_dotenv()

DEFAULT_SYMBOLS = ["SPX", "NDX", "SPY", "QQQ", "IWM", "GLD", "TLT", "NVDA"]

_INDEX_EXCHANGES: dict[str, str] = {
    "SPX": "CBOE",
    "VIX": "CBOE",
    "VIX9D": "CBOE",
    "VIX1D": "CBOE",
    "XSP": "CBOE",
    "NDX": "NASDAQ",
    "RUT": "RUSSELL",
    "DJX": "CBOE",
}


def build_underlying_contract(symbol: str) -> Contract:
    """Define the UNDERLYING contract (Index for SPX/NDX/RUT, Stock on SMART otherwise)."""
    sym = symbol.upper()
    exchange = _INDEX_EXCHANGES.get(sym)
    if exchange:
        return Index(sym, exchange, "USD")
    return Stock(sym, "SMART", "USD")


def fetch_historical_vol(
    ib: IB,
    contract: Contract,
    what_to_show: str = "OPTION_IMPLIED_VOLATILITY",
    duration_str: str = "1 Y",
    bar_size: str = "1 day",
    use_rth: bool = True,
) -> pd.DataFrame:
    """Request historical 30-day volatility bars and convert directly via util.df(bars)."""
    bars = ib.reqHistoricalData(
        contract,
        endDateTime="",
        durationStr=duration_str,
        barSizeSetting=bar_size,
        whatToShow=what_to_show,
        useRTH=use_rth,
        formatDate=1,
    )
    if not bars:
        return pd.DataFrame()
    df = util.df(bars)
    if df is None or df.empty:
        return pd.DataFrame()
    df["close_pct"] = (df["close"] * 100.0).round(2)
    return df


def fetch_streaming_vol_snapshot(
    ib: IB,
    contracts: list[Contract],
    wait_seconds: float = 3.0,
) -> pd.DataFrame:
    """Request streaming Generic Tick 106 (30d IV) and 104 (30d HV) across underlyings."""
    ib.reqMarketDataType(4)  # 4 = Delayed-Frozen fallback if live options quote isn't subscribed
    tickers = [ib.reqMktData(c, genericTickList="104,106") for c in contracts]
    ib.sleep(wait_seconds)

    rows = []
    for c, t in zip(contracts, tickers, strict=True):
        iv = t.impliedVolatility
        hv = t.histVolatility
        rows.append(
            {
                "symbol": c.symbol,
                "secType": c.secType,
                "exchange": c.exchange,
                "spot": t.marketPrice(),
                "tick_106_iv": iv,
                "tick_106_iv_pct": round(iv * 100.0, 2) if pd.notna(iv) else None,
                "tick_104_hv": hv,
                "tick_104_hv_pct": round(hv * 100.0, 2) if pd.notna(hv) else None,
            }
        )
        ib.cancelMktData(c)
    return pd.DataFrame(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=DEFAULT_SYMBOLS,
        help="Underlying symbols to query (default: SPX NDX SPY QQQ IWM GLD TLT NVDA)",
    )
    parser.add_argument("--duration", default="1 Y", help="IBKR durationStr (default: '1 Y')")
    parser.add_argument(
        "--bar-size", default="1 day", help="IBKR barSizeSetting (default: '1 day')"
    )
    parser.add_argument(
        "--use-rth",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Regular Trading Hours only (default: True)",
    )
    parser.add_argument(
        "--include-rv",
        action="store_true",
        help="Also fetch whatToShow='HISTORICAL_VOLATILITY'",
    )
    parser.add_argument(
        "--include-stream",
        action="store_true",
        help="Also fetch streaming Generic Tick 106 (IV) & 104 (HV)",
    )
    parser.add_argument("--host", default=None, help="Override IBKR host (default from IbkrConfig)")
    parser.add_argument(
        "--port", type=int, default=None, help="Override IBKR port (default from IbkrConfig)"
    )
    parser.add_argument("--client-id", type=int, default=65, help="IBKR clientId (default: 65)")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = IbkrConfig.load()
    host = args.host or cfg.host
    port = args.port or cfg.port

    ib = IB()
    print(f"Connecting to IBKR at {host}:{port} (clientId={args.client_id})...")
    ib.connect(host, port, clientId=args.client_id)

    try:
        metrics = ["OPTION_IMPLIED_VOLATILITY"]
        if args.include_rv:
            metrics.append("HISTORICAL_VOLATILITY")

        qualified_contracts: list[Contract] = []
        summary_rows: list[dict[str, object]] = []
        iv_tails: dict[str, pd.DataFrame] = {}

        for sym in args.symbols:
            contract = build_underlying_contract(sym)
            qualified = ib.qualifyContracts(contract)
            if not qualified:
                print(f"[{sym}] Could not qualify contract: {contract}")
                continue
            qc = qualified[0]
            qualified_contracts.append(qc)

            for metric in metrics:
                df = fetch_historical_vol(
                    ib,
                    qc,
                    what_to_show=metric,
                    duration_str=args.duration,
                    bar_size=args.bar_size,
                    use_rth=args.use_rth,
                )
                if not df.empty:
                    if metric == "OPTION_IMPLIED_VOLATILITY":
                        iv_tails[qc.symbol] = df[
                            ["date", "open", "high", "low", "close", "close_pct"]
                        ].tail(5)
                    summary_rows.append(
                        {
                            "symbol": qc.symbol,
                            "secType": qc.secType,
                            "exchange": qc.exchange,
                            "whatToShow": metric,
                            "bars": len(df),
                            "first_date": df["date"].iloc[0],
                            "last_date": df["date"].iloc[-1],
                            "min_pct": round(float(df["close_pct"].min()), 2),
                            "median_pct": round(float(df["close_pct"].median()), 2),
                            "last_pct": round(float(df["close_pct"].iloc[-1]), 2),
                        }
                    )
                else:
                    summary_rows.append(
                        {
                            "symbol": qc.symbol,
                            "secType": qc.secType,
                            "exchange": qc.exchange,
                            "whatToShow": metric,
                            "bars": 0,
                            "first_date": None,
                            "last_date": None,
                            "min_pct": None,
                            "median_pct": None,
                            "last_pct": None,
                        }
                    )
                ib.sleep(0.3)

        print("\n=== Historical Volatility Summary ===")
        if summary_rows:
            print(pd.DataFrame(summary_rows).to_string(index=False))

        for sym, tail_df in iv_tails.items():
            print(f"\n--- {sym} OPTION_IMPLIED_VOLATILITY (last 5 daily bars) ---")
            print(tail_df.to_string(index=False))

        if args.include_stream and qualified_contracts:
            print("\n=== Streaming Generic Tick 106 (30d IV) & 104 (30d HV) ===")
            print(fetch_streaming_vol_snapshot(ib, qualified_contracts).to_string(index=False))
    finally:
        ib.disconnect()


if __name__ == "__main__":
    main()
