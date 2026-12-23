---
date_created: 2026-12-23
description: IBKR TWS API 30-day historical ATM-forward implied volatility (OPTION_IMPLIED_VOLATILITY) methodology, history depth, example script usage, and skew/term-structure reconstruction notes.
pull_request: https://github.com/jwplatta/tractatus/pull/48
---

# IBKR Historical 30-Day ATM-Forward Implied Volatility Research

This note summarizes how Interactive Brokers computes and serves 30-day implied volatility through the TWS / IB Gateway API (`ib_async`), how far back daily and intraday bars are available, why it is evaluated at the forward price ("ATM-forward"), storage/pacing estimates, and how to use the series in `tractatus` (`tractatus.implied_volatility` + `tractatus fetch iv`).

- Production CLI & Iceberg ingestion: **`tractatus fetch iv`** (`src/tractatus/ibkr/fetch_iv.py` → `tractatus.implied_volatility`)
- Exploratory standalone script (also demonstrates `HISTORICAL_VOLATILITY` & streaming Generic Tick `106`): **`scripts/fetch_ibkr_historical_iv.py`**

---

## 1. Lakehouse Table & CLI Usage (`tractatus fetch iv`)

`tractatus fetch iv` pulls historical `OPTION_IMPLIED_VOLATILITY` bars from TWS / IB Gateway, automatically clamps `--start-date` forward to IBKR's `headTimestamp` for newer listings, deduplicates against existing rows, and appends to `tractatus.implied_volatility` (`src/tractatus/catalog/schemas/implied_volatility.py`):

```bash
uv run tractatus fetch iv \
  --symbol IBB \
  --freq daily \
  --start-date 2015-01-01 \
  --end-date 2026-12-21 \
  --verbose
```

- **Schema (`tractatus.implied_volatility`):** `symbol`, `interval` (`'1min'`, `'5min'`, `'1h'`, `'daily'`), `datetime` (UTC `timestamptz`), `open`, `high`, `low`, `close`, `provider`. (`volume`, `average`, and `barCount` are omitted because IBKR populates dummy placeholders `1.0`, `high`, and `0` on volatility bars.)
- **Units:** Stored unmodified as **raw annualized decimals** (`0.1315` = `13.15%`), matching upstream IBKR output. Multiply by `100.0` when comparing against percentage-point series (`options.volatility`, `VIX` candles, or `tractatus.calc.vol.realized_vol()`).

---

## 2. TWS API Endpoints & Standalone Script Usage

IBKR exposes three volatility endpoints on **underlying** contracts (`Index` for `SPX`, `NDX`, `RUT`, `DJX`, `XSP`; `Stock` on `SMART` for ETFs and equities — never pass an `Option` contract):

| Data | API Call (`ib_async`) | Parameter / Field | Notes |
|---|---|---|---|
| **Historical 30d IV** | `ib.reqHistoricalData(contract, ...)` | `whatToShow="OPTION_IMPLIED_VOLATILITY"` | Annualized decimal (`0.1262` = `12.62%`). Returns OHLC bars of IBKR's 30d ATM-forward IV. |
| **Streaming 30d IV** | `ib.reqMktData(contract, genericTickList="106")` | `ticker.impliedVolatility` | Live 30d IV; matches today's partial daily `OPTION_IMPLIED_VOLATILITY` `close` to 4+ decimal places. |
| **Historical 30d RV** | `ib.reqHistoricalData(contract, ...)` (or tick `"104"`) | `whatToShow="HISTORICAL_VOLATILITY"` / `ticker.histVolatility` | Server-side realized vol; can spike across unadjusted stock splits (prefer computing RV from split-adjusted `tractatus.candles` via `tractatus.calc.vol.realized_vol`). |

### Running the Example Script

```bash
# Fetch 1Y daily 30-day ATM-forward IV across default index, ETF, and stock underlyings
uv run python scripts/fetch_ibkr_historical_iv.py

# Include historical realized volatility and live streaming Generic Tick 106 / 104
uv run python scripts/fetch_ibkr_historical_iv.py \
  --symbols SPX NDX SPY QQQ IWM GLD TLT NVDA \
  --duration "1 Y" \
  --bar-size "1 day" \
  --include-rv \
  --include-stream
```

Minimal standalone `ib_async` pattern used in `scripts/fetch_ibkr_historical_iv.py`:

```python
from ib_async import IB, Index, Stock, util

ib = IB()
ib.connect("127.0.0.1", 4002, clientId=65)  # 4002 = paper Gateway, 4001 = live Gateway

contract = Index("SPX", "CBOE", "USD")  # or Stock("SPY", "SMART", "USD")
ib.qualifyContracts(contract)

bars = ib.reqHistoricalData(
    contract,
    endDateTime="",
    durationStr="1 Y",
    barSizeSetting="1 day",
    whatToShow="OPTION_IMPLIED_VOLATILITY",
    useRTH=True,
    formatDate=1,
)

df = util.df(bars)
df["close_pct"] = (df["close"] * 100.0).round(2)
ib.disconnect()
```

---

## 3. Q&A: Methodology, Forward Strike, History Depth & Surface Reconstruction

### Q: Why is it called "ATM-Forward" IV rather than just "ATM" IV?

- **ATM-Spot ($K = S_0$)** evaluates implied volatility at today's spot price $S_0$, whereas **ATM-Forward ($K = F_T \approx S_0 e^{(r - q)T}$)** evaluates the fitted strike parabola at the **expected future underlying price at expiration $T$** — the strike where discounted call and put prices are equal by put-call parity ($C = P$, roughly the 50-delta / zero-net-delta straddle).
- Because equity put skew slopes downward ($\partial \sigma / \partial K < 0$) and risk-free rates / dividends shift $F_T$ away from $S_0$ (e.g., ~25–50 SPX points at ~5% rates over 30–60 DTE), reading IV at $S_0$ would artificially drift up or down the put-skew curve whenever interest rates or dividends change, even if the volatility surface itself did not move. Evaluating at $K = F_T$ provides a rate- and dividend-neutral center point where OTM puts ($K < F_T$) and OTM calls ($K > F_T$) meet cleanly.

---

### Q: What specifically is `OPTION_IMPLIED_VOLATILITY` an IV of?

It is IBKR's **constant-maturity 30-calendar-day ATM-forward implied volatility ($V_{30}$)** — **not** a VIX-style model-free strip across all OTM strikes:

1. **Two consecutive monthly expirations:** IBKR selects two consecutive monthly expirations bracketing a **30-calendar-day** forward horizon, requiring the front expiration to have **at least 8 calendar days** remaining (excluding near-expiry <8 DTE pin/gamma noise; if the front expiry is > 60 DTE, $V_{30}$ is not computed).
2. **4-strike parabola fit evaluated at the forward price:** For each of the two expirations, IBKR takes the **8 options (calls and puts) across the 4 strikes closest to the market**, backs out individual contract IVs (Black–Scholes for European index options like `SPX`/`NDX`; 100-step binomial tree incorporating SOFR rates and projected discrete dividends for American equity/ETF options), fits a **parabola in strike**, and evaluates that parabola at the expiration's **expected forward underlying price $F_T$** to obtain ATM-forward volatilities $\sigma_1$ and $\sigma_2$.
3. **Linear interpolation in variance to 30 calendar days:** Total 30-day variance is linearly interpolated (or extrapolated when $T_1 > 30$) from $\sigma_1^2 T_1$ and $\sigma_2^2 T_2$, and $V_{30}$ is reported as the square root (annualized decimal).
4. **Difference vs. VIX:** VIX integrates $1/K^2$-weighted OTM put and call prices across the full strike strip, so VIX embeds OTM put skew / tail convexity and typically trades ~1.5–3+ vol points higher than `SPX` `OPTION_IMPLIED_VOLATILITY`. IBKR's $V_{30}$ isolates pure **30-day ATM-forward volatility**, making it directly comparable across indices, ETFs, and single stocks (`SPX` and `SPY` both printed `12.62%` in our `2026-12-23` live test).

---

### Q: How far back can we get bars?

Tested live against IB Gateway (`127.0.0.1:4002`) via `ib.reqHeadTimeStamp(..., whatToShow="OPTION_IMPLIED_VOLATILITY")` and multi-year historical pulls:

| Granularity (`barSizeSetting`) | Recommended Chunk (`durationStr`) | Verified Lookback Depth | Live Test Result (`SPX` / `SPY`) |
|---|---|---|---|
| **`"1 day"`** | `"1 Y"` (or up to `"20 Y"` in 1 call) | **~21 years (back to `2006-01-06`)** | `reqHeadTimeStamp` = `2006-01-06 14:30:00 UTC` on `SPX`, `NDX`, `SPY`, `QQQ`, `IWM`, `TLT`, `NVDA` (`2008-06-03` on `GLD`). Single `"20 Y"` call returned ~5,020 daily bars in ~1.5s; stepping `endDateTime` to `20070105 23:59:59 UTC` returned the remaining 2006 bars back to `2006-01-06`. |
| **`"1 hour"`** | `"1 M"` | **8+ years** | Verified full RTH hourly bars in `2018-01`, `2022-01`, and `2026-12` (`141–147` bars/month). *(Note: `"1 Y"` at `"1 hour"` times out; chunk by `"1 M"`.)* |
| **`"5 mins"`** | `"1 W"` | **4.5+ years** | Verified full 390-bar RTH weeks in `2022-06`, `2025-06`, and `2026-12`. |
| **`"1 min"`** | `"1 D"` | **2+ years** | Verified full 390-bar RTH sessions in `2024-12`, `2025-12`, and `2026-06`. |

### Q: How much storage and download time does 10 years × 100 underlyings require?

| Granularity | Rows (100 Symbols × 10 Y) | Zstd Parquet Size | IBKR Requests | Estimated Download Time |
|---|---:|---:|---:|---|
| **`daily`** | ~252,000 | **~5 – 8 MB** | 100 (`"10 Y"`) or 1,000 (`"1 Y"` chunks) | **~1–2 min** (`"10 Y"`) or **~10–15 min** (`"1 Y"` chunks via `tractatus fetch iv`) |
| **`1h`** *(7 RTH bars/day)* | ~1.76 million | **~35 – 50 MB** | ~12,000 (`"1 M"` chunks) | **~3.5 hours** *(IBKR HMDS pacing: ~60 req / 10 min)* |
| **`5min`** *(~4.5 Y max)* | ~8.8 million | **~180 – 240 MB** | ~23,400 (`"1 W"` chunks) | **~6.5 hours** *(pacing-bound)* |

---

### Q: Since 30d ATM-forward IV lacks skew, open interest, and volume, can we simulate skew by calibrating to our sampled option chains under similar conditions?

**Yes — for a 30–45 DTE universe diversification and vol-regime backtest, this is a reasonable approximation, with two guardrails:**

- At 30–45 DTE, ATM IV level and changes drive the majority (~75–85%) of short-vol P&L variance, so anchoring multi-year history on IBKR's true 30d ATM-forward IV captures the primary vol dynamics.
- **Condition skew on market stress:** Calibrate normalized wing skew ($\sigma(\Delta)/\sigma_{\text{ATM}}$ or $\sigma(\Delta) - \sigma_{\text{ATM}}$) from the sampled Schwab option chains (`s3://tractatus-lakehouse/options/schwab/YYYY/MM/DD/{root}_samples_YYYY-MM-DD.parquet`) conditioned on **ATM IV level/spike and recent underlying return** so put-skew steepening during selloffs is preserved (for `SPX`, pairing historical `VIX - SPX_ATM_IV` provides an even cleaner skew anchor).
- **Scope boundary:** Use the synthetic multi-year wing series as a **structural correlation and tail co-movement screen**, not an execution-cost backtest (since historical bid-ask spread blowouts and OI/volume aren't present), and validate actual spreads and liquidity directly on the 2026 option-chain archive.

---

### Q: Can we reconstruct the ATM IV of different expiries (e.g., 7 DTE and 45 DTE) from the 30d ATM-forward IV?

**Not exactly / deterministically from the single 30d series alone** (compressing $\sigma_1^2 T_1$ and $\sigma_2^2 T_2$ into a single 30-day variance drops the term-structure slope), **but we can approximate other tenors with accuracy that depends on the target DTE:**

- **45 DTE (High accuracy):** Because 45 DTE sits close to 30 DTE on the slow-moving part of the curve ($\sigma_{45} \approx \sigma_{30}$ within ~0.5–1.5 vol points on normal sessions), a mean-reverting variance curve ($\sigma_T^2 = \sigma_\infty^2 + (\sigma_{30}^2 - \sigma_\infty^2)\frac{30}{T}$, where $\sigma_\infty$ is a slow trailing EWMA of $\sigma_{30}$) captures contango ($\sigma_{30} < \sigma_\infty$) and backwardation ($\sigma_{30} > \sigma_\infty$) well.
- **7 DTE (Harder — requires a short-dated vol index or event conditioning):**
  - **For `SPX` (and `SPY` by proxy):** Pull IBKR candles for **`VIX9D`**, **`VIX`**, and **`VIX3M`** alongside `SPX` 30d ATM IV — scaling `SPX` 30d ATM IV by the observed historical `VIX9D / VIX` ratio recovers 7–9 DTE ATM IV whipsaws directly.
  - **For single stocks & other ETFs:** Extrapolating 7 DTE IV from $\sigma_{30}$ and short-window realized vol ($RV_{5d}/IV_{30d}$) captures broad market stress but will miss **earnings-week / event IV kinks** unless conditioned on historical earnings dates.

---

## 4. Related Code & Data Paths

- **Lakehouse schema & normalizer:** `src/tractatus/catalog/schemas/implied_volatility.py`, `src/tractatus/catalog/normalize/implied_volatility.py`
- **Production IBKR IV backfill CLI:** `src/tractatus/ibkr/fetch_iv.py` (`tractatus fetch iv`)
- **Exploratory IBKR volatility script:** `scripts/fetch_ibkr_historical_iv.py`
- **IBKR connection & config helpers:** `src/tractatus/ibkr/config.py`, `src/tractatus/ibkr/connection.py`
- **IBKR underlying candle backfill CLI:** `src/tractatus/ibkr/fetch_candles.py` (`tractatus fetch candles`)
- **Pure volatility & skew analytics:** `src/tractatus/calc/vol.py`, `src/tractatus/calc/fixed_strike_vol.py`, `src/tractatus/calc/iv_zscore.py`
- **Underlying candles table (for RV & VIX/VIX9D comparisons):** `tractatus.candles` in `s3://tractatus-iceberg/tractatus/candles/`
- **Sampled 2026 option chains (for skew calibration):** `s3://tractatus-lakehouse/options/schwab/YYYY/MM/DD/{root}_samples_YYYY-MM-DD.parquet`
- **Cross-sectional research notebook:** `/Users/jplatta/repos/research/experiments/quant/short-vol-long-horizon/liq-and-corr.ipynb`
