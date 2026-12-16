# Market Simulator: Approach and Code Structure

How FinAlly generates realistic, live-moving stock prices when `MASSIVE_API_KEY` is not set. The simulator is the **default** data source. It needs no network or API key and runs in-process.

> **Status:** implemented in `backend/app/market/simulator.py` and `seed_prices.py`, with 29 unit tests in `tests/market/test_simulator*.py`. The calibration figures below were measured from the actual code on 2026-12-16. The interface it implements is specified in `MARKET_INTERFACE.md`. Try it with `cd backend && uv run market_data_demo.py`.

---

## 1. Goals

| Goal | How it is met |
|---|---|
| Looks like a real market | Geometric Brownian Motion, per-ticker volatility calibrated to realistic annual vol |
| Prices never go negative | GBM is multiplicative (`exp(...)` > 0) |
| Stocks move together | Sector correlation via Cholesky decomposition |
| Something to look at during a demo | Random 2–5% "event" jumps, about every 50 s across 10 tickers |
| Matches the Massive source | Same `MarketDataSource` interface, writes the same `PriceCache` |
| Cheap | One numpy normal draw plus one 10×10 mat-vec per 500 ms tick |

Non-goals: order-book simulation, intraday seasonality, market hours, mean reversion, or fundamentals. Prices move 24/7.

---

## 2. The Model

### 2.1 Geometric Brownian Motion

Each tick, for each ticker *i*:

```
S_i(t+Δt) = S_i(t) · exp( (μ_i − σ_i²/2)·Δt  +  σ_i·√Δt · Z_i )
```

| Symbol | Meaning | Source |
|---|---|---|
| `S_i` | price | starts at `SEED_PRICES[i]` |
| `μ_i` | annualised drift | `TICKER_PARAMS[i]["mu"]` (0.03–0.08) |
| `σ_i` | annualised volatility | `TICKER_PARAMS[i]["sigma"]` (0.17–0.50) |
| `Δt` | tick length as a fraction of a **trading year** | `0.5 s / (252 · 6.5 · 3600 s)` = **8.48 × 10⁻⁸** |
| `Z_i` | correlated standard normal | §2.2 |

The `−σ²/2` term is the Itô correction: it makes `E[S(t)] = S(0)·e^{μt}`. Measuring Δt in *trading* seconds means one wall-clock hour of simulation shows about one trading hour of real volatility.

### 2.2 Correlated shocks (Cholesky)

Independent draws `z ~ N(0, I)` become correlated draws with `Z = L·z`, where `L = cholesky(C)` and `C` is the pairwise correlation matrix built from sector groups:

| Pair | ρ | Constant |
|---|---|---|
| Both in **tech** (AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX) | 0.6 | `INTRA_TECH_CORR` |
| Both in **finance** (JPM, V) | 0.5 | `INTRA_FINANCE_CORR` |
| Either is **TSLA** (checked first; TSLA "does its own thing") | 0.3 | `TSLA_CORR` |
| Anything else (cross-sector, unknown tickers) | 0.3 | `CROSS_GROUP_CORR` |

`C` is rebuilt, and `L` recomputed, whenever a ticker is added or removed. That is O(n²) to build and O(n³) to factor, which is trivial for n < 50. Because every off-diagonal value lies in {0.3, 0.5, 0.6} under this block structure, `C` stays positive-definite. The smallest eigenvalue for the default 10 is 0.40, and 50 unknown tickers (all 0.3) also factor cleanly.

**Measured** (20,000 ticks, events off): AAPL–MSFT 0.59, JPM–V 0.50, AAPL–JPM 0.30, TSLA–NVDA 0.29. These match the targets.

### 2.3 Random events (jumps)

After the GBM step, each ticker independently has probability `event_probability` (default **0.001**) of a shock:

```python
if random.random() < event_prob:
    price *= 1 + random.uniform(0.02, 0.05) * random.choice([-1, 1])
```

At 2 ticks/s, that is one event per ticker about every 500 s, and **about every 50 s somewhere among 10 tickers**. A 2–5% jump is 4–10× a typical hourly move, so it stands out on the charts. Shocks are not correlated across tickers.

### 2.4 Calibration: what users actually see

From `TICKER_PARAMS` and `Δt` (1σ moves):

| Ticker | σ | Per tick (0.5 s) | ≈ $ per tick | Per hour | Per trading day |
|---|---|---|---|---|---|
| V | 0.17 | 0.0050% | $0.014 | 0.42% | 1.07% |
| JPM | 0.18 | 0.0052% | $0.010 | 0.44% | 1.13% |
| MSFT | 0.20 | 0.0058% | $0.024 | 0.49% | 1.26% |
| AAPL | 0.22 | 0.0064% | $0.012 | 0.54% | 1.39% |
| GOOGL | 0.25 | 0.0073% | $0.013 | 0.62% | 1.57% |
| AMZN | 0.28 | 0.0082% | $0.015 | 0.69% | 1.76% |
| META | 0.30 | 0.0087% | $0.044 | 0.74% | 1.89% |
| NFLX | 0.35 | 0.0102% | $0.061 | 0.86% | 2.20% |
| NVDA | 0.40 | 0.0116% | $0.093 | 0.99% | 2.52% |
| TSLA | 0.50 | 0.0146% | $0.036 | 1.24% | 3.15% |

Implications:
- **Per-tick moves are about a cent.** The cache rounds to $0.01, so on low-priced, low-vol names some ticks round to an unchanged price and get `direction = "flat"`, with no flash. That reads like a real tape. If a demo needs livelier boards, raise σ or add a time-scale factor (§6), rather than changing Δt in callers.
- Drift `μ` hardly matters over a session (≈ 0.00002% per hour). It's there for correctness, not for visible trend.
- The simulator keeps full-precision prices internally and rounds only on output, so rounding never compounds.

---

## 3. Seed Data (`seed_prices.py`)

Constants only, with no logic:

```python
SEED_PRICES = {"AAPL": 190.00, "GOOGL": 175.00, "MSFT": 420.00, "AMZN": 185.00, "TSLA": 250.00,
               "NVDA": 800.00, "META": 500.00, "JPM": 195.00, "V": 280.00, "NFLX": 600.00}

TICKER_PARAMS = {"AAPL": {"sigma": 0.22, "mu": 0.05}, ..., "TSLA": {"sigma": 0.50, "mu": 0.03},
                 "NVDA": {"sigma": 0.40, "mu": 0.08}, "JPM": {"sigma": 0.18, "mu": 0.04}, ...}
DEFAULT_PARAMS = {"sigma": 0.25, "mu": 0.05}          # for tickers not listed

CORRELATION_GROUPS = {"tech": {...7 tickers...}, "finance": {"JPM", "V"}}
INTRA_TECH_CORR, INTRA_FINANCE_CORR, CROSS_GROUP_CORR, TSLA_CORR = 0.6, 0.5, 0.3, 0.3
```

- The seeds are illustrative, not current market prices, and that's fine because the data is simulated anyway. To add a default ticker, add one line to each of `SEED_PRICES` and `TICKER_PARAMS`, and optionally put it in a correlation group.
- **Dynamically added tickers** (via the watchlist or AI chat) that aren't in the table start at `random.uniform(50, 300)` with `DEFAULT_PARAMS` and correlation 0.3 to everything.

---

## 4. Code Structure (`simulator.py`)

Two classes with a deliberate split: **pure maths** vs **async plumbing**.

```
GBMSimulator                       ← synchronous, no I/O, no asyncio: easy to unit-test
  __init__(tickers, dt=DEFAULT_DT, event_probability=0.001)
  step() -> dict[str, float]       ← hot path: advance one Δt, return rounded prices
  add_ticker(t) / remove_ticker(t) ← mutate state, rebuild Cholesky
  get_price(t) -> float | None
  get_tickers() -> list[str]
  _add_ticker_internal(t)          ← add without rebuilding (batch init)
  _rebuild_cholesky()
  _pairwise_correlation(t1, t2)    ← staticmethod, sector rules from seed_prices

SimulatorDataSource(MarketDataSource)   ← async adapter around GBMSimulator
  __init__(price_cache, update_interval=0.5, event_probability=0.001)
  start(tickers)   → build GBMSimulator, seed cache with initial prices, create task
  stop()           → cancel task (idempotent)
  add_ticker(t)    → sim.add_ticker + seed cache immediately (price visible at once)
  remove_ticker(t) → sim.remove_ticker + cache.remove
  get_tickers()
  _run_loop()      → while True: prices = sim.step(); cache.update(...) each; sleep(interval)
```

### 4.1 The hot path

```python
def step(self) -> dict[str, float]:
    n = len(self._tickers)
    if n == 0:
        return {}
    z = np.random.standard_normal(n)
    if self._cholesky is not None:          # None when n == 1
        z = self._cholesky @ z
    out = {}
    for i, t in enumerate(self._tickers):
        mu, sigma = self._params[t]["mu"], self._params[t]["sigma"]
        self._prices[t] *= math.exp((mu - 0.5 * sigma**2) * self._dt
                                    + sigma * math.sqrt(self._dt) * z[i])
        if random.random() < self._event_prob:
            self._prices[t] *= 1 + random.uniform(0.02, 0.05) * random.choice([-1, 1])
        out[t] = round(self._prices[t], 2)
    return out
```

`self._tickers` (an ordered list) defines the row and column order of the Cholesky matrix. Adding or removing a ticker must update the list, the dicts and the matrix together, which `add_ticker` and `remove_ticker` do.

### 4.2 The loop

```python
async def _run_loop(self) -> None:
    while True:
        try:
            for ticker, price in self._sim.step().items():
                self._cache.update(ticker=ticker, price=price)
        except Exception:
            logger.exception("Simulator step failed")    # never let the task die
        await asyncio.sleep(self._interval)
```

- The whole step runs synchronously between `await`s, so `add_ticker` and `remove_ticker`, which also run on the event loop, can never interleave with it. No lock is needed inside the simulator.
- The cadence is "step time + 0.5 s", not a fixed rate. That's fine here because the step takes microseconds.
- The cache's `version` changes every tick, so the SSE stream emits every 500 ms.

---

## 5. Lifecycle Example

```python
from app.market import PriceCache
from app.market.simulator import SimulatorDataSource

cache = PriceCache()
sim = SimulatorDataSource(cache)                 # usually via create_market_data_source(cache)
await sim.start(["AAPL", "MSFT", "TSLA"])        # cache already has 3 seeded prices
await sim.add_ticker("PYPL")                     # random seed $50–300, priced immediately
await asyncio.sleep(2)                           # ~4 ticks
print(cache.get("AAPL").to_dict())               # {"price": 190.03, "direction": "up", ...}
await sim.remove_ticker("TSLA")                  # gone from sim and cache
await sim.stop()
```

Standalone maths, for tests and notebooks:

```python
import numpy as np, random
np.random.seed(42); random.seed(42)
g = GBMSimulator(["AAPL", "MSFT"], event_probability=0.0)
path = [g.step()["AAPL"] for _ in range(7200)]   # one simulated hour
```

---

## 6. Planned Improvements (small, optional)

| Change | Why |
|---|---|
| Inject an RNG: `GBMSimulator(..., rng: np.random.Generator | None = None)` and use `rng.standard_normal` / `rng.random` everywhere, including the event draws and the random seed price | Deterministic tests and E2E runs without seeding global state. Today the code uses the global `np.random` and `random`. |
| `time_scale: float = 1.0` multiplier on Δt, with an env var such as `SIM_TIME_SCALE` | Livelier demo boards (for example ×10 gives about a 1.7% AAPL move per hour) without touching the maths. |
| Normalise tickers (`.strip().upper()`) in `SimulatorDataSource.add_ticker` / `remove_ticker` | Parity with `MassiveDataSource` (see `MARKET_INTERFACE.md` §8.3). |
| Deterministic seed for unknown tickers (e.g. hash the symbol into $50–300) | The same ticker gets the same starting price across restarts, which is less jarring. |
| Optional sector map for common non-default tickers (PYPL → finance, AMD/INTC → tech) | Correlations for symbols users add through the AI chat. |

None of these changes the public interface.

---

## 7. Testing Strategy

Covered today (`tests/market/test_simulator.py`, `test_simulator_source.py`):
- `step()` returns all tickers, positive prices, rounded to 2 dp; an empty simulator returns `{}`
- add/remove keeps the list, the dicts and the Cholesky shape in sync; duplicate add and missing remove are no-ops
- unknown tickers get a price in $50–300 and default params
- pairwise correlation rules (tech, finance, TSLA, cross)
- `SimulatorDataSource`: start seeds the cache, the loop updates it, add/remove reflect in the cache, stop shuts down cleanly, the loop survives an exception, and a custom interval or event probability is respected

Worth adding:
- **Statistical checks** (seeded, events off, about 20k steps): the empirical correlation of log returns is within ±0.05 of target, and the std of per-tick log returns ≈ `σ·√Δt`.
- **Event rate:** with `event_probability=1.0`, every tick's move falls within ±2–5% of the GBM step.
