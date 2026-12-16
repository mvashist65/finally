# Market Data Backend: Detailed Design

The implementation design for FinAlly's market data layer: one unified Python API, backed by a **GBM simulator** (default) or the **Massive REST API** (when `MASSIVE_API_KEY` is set). Every module is given in full, with tests and integration examples.

> **Status:** design, written 2026-12-16. It supersedes `archive/MARKET_DATA_DESIGN.md`. It brings together `MARKET_INTERFACE.md` (the contract), `MARKET_SIMULATOR.md` (the maths) and `MASSIVE_API.md` (the API research), and it fixes every defect found in the 2026-12-16 code review (listed in §15).
>
> **Verified:** every block in this document headed `# backend/app/market/...` or `# backend/tests/market/...` was extracted into a scratch package and run against `massive==2.2.0`, `numpy` and `fastapi` from `backend/uv.lock`. All the tests in §13 pass. The integration snippets in §11 are illustrative, because the DB and API layers don't exist yet.

---

## Table of Contents

1. [Goals and Constraints](#1-goals-and-constraints)
2. [Architecture](#2-architecture)
3. [Module Layout](#3-module-layout)
4. [Data Model: `models.py`](#4-data-model-modelspy)
5. [Price Cache: `cache.py`](#5-price-cache-cachepy)
6. [Ticker Normalisation: `tickers.py`](#6-ticker-normalisation-tickerspy)
7. [Unified Interface: `interface.py`](#7-unified-interface-interfacepy)
8. [Simulator: `seed_prices.py` and `simulator.py`](#8-simulator)
9. [Massive Client: `massive_client.py`](#9-massive-client-massive_clientpy)
10. [Factory and SSE: `factory.py`, `stream.py`, `__init__.py`](#10-factory-sse-and-package-exports)
11. [Integration with the Rest of the Backend](#11-integration-with-the-rest-of-the-backend)
12. [Frontend Contract (SSE Wire Format)](#12-frontend-contract-sse-wire-format)
13. [Tests](#13-tests)
14. [Configuration Reference](#14-configuration-reference)
15. [Changes from the Current Code](#15-changes-from-the-current-code)

---

## 1. Goals and Constraints

| Requirement (from PLAN.md) | How the design meets it |
|---|---|
| Simulator by default, Massive if `MASSIVE_API_KEY` is set | `create_market_data_source()` reads the env var once at startup (§10.1) |
| Both implement **one interface**; downstream code is source-agnostic | `MarketDataSource` ABC (§7); consumers read only `PriceCache` |
| Simulator: GBM, ~500 ms, correlated, random 2–5% events, realistic seeds | `GBMSimulator` (§8) |
| Massive: REST polling of the watched tickers, 15 s on the free tier | `MassiveDataSource` (§9). Snapshot mode on paid plans, **end-of-day mode on free keys** (a free key can't call snapshots) |
| Shared in-memory cache: latest price, previous price, timestamp | `PriceCache` (§5) |
| SSE at `GET /api/stream/prices`, ~500 ms, direction included | `create_stream_router()` (§10.2) |
| Never crash the app | Every background loop catches and logs; the cache keeps the last good price |

**Non-goals:** order books, market hours in the simulator, WebSocket feeds, historical bars on page load (charts fill progressively from SSE, PLAN.md §2).

---

## 2. Architecture

```
                         env: MASSIVE_API_KEY, MASSIVE_POLL_INTERVAL, SIM_TIME_SCALE, ...
                                         │
                                         ▼
                           create_market_data_source(cache)
                                         │ returns ONE of
                 ┌───────────────────────┴────────────────────────┐
                 ▼                                                ▼
       SimulatorDataSource                               MassiveDataSource
       └─ GBMSimulator (pure maths, sync)                └─ RESTClient (sync, via asyncio.to_thread)
          step() every 0.5 s                                mode "snapshot": get_snapshot_all, 15 s
                                                            mode "eod":      get_grouped_daily_aggs, 15 min
                 │ cache.update(...)                              │ cache.update(...)
                 └───────────────────────┬────────────────────────┘
                                         ▼
                        PriceCache  (thread-safe, versioned, latest PriceUpdate per ticker)
          ┌───────────────────┬──────────┴──────────┬────────────────────┬─────────────────┐
          ▼                   ▼                     ▼                    ▼                 ▼
   SSE /api/stream/prices  POST /api/portfolio/trade  GET /api/portfolio  GET /api/watchlist  LLM chat context
```

**Principles**
1. **Push, don't pull.** Sources write into the cache on their own schedule; nobody asks a source for a price. That keeps the 0.5 s simulator cadence and the 15 s Massive cadence separate from consumers.
2. **One data type leaves the layer:** the immutable `PriceUpdate`.
3. **One owner.** The FastAPI lifespan creates exactly one cache and one source, starts it, and stops it.
4. **Normalise at the boundary.** Tickers are upper-cased and validated once (§6), and the sources normalise again defensively.
5. **Single event loop.** Every cache *write* happens on the asyncio loop. The only thread is the Massive HTTP call, which returns data and doesn't write. The cache lock still protects readers and any future threaded writer.

---

## 3. Module Layout

```
backend/app/market/
├── __init__.py        # Public API: import only from app.market
├── models.py          # PriceUpdate (frozen dataclass)
├── cache.py           # PriceCache
├── tickers.py         # normalize_ticker(), InvalidTickerError           (new)
├── interface.py       # MarketDataSource (ABC)
├── seed_prices.py     # Seed prices, GBM params, sector correlation config
├── simulator.py       # GBMSimulator + SimulatorDataSource
├── massive_client.py  # MassiveDataSource, extract_snapshot_quote(), Quote
├── factory.py         # create_market_data_source() + env parsing
└── stream.py          # create_stream_router(), price_event_stream()

backend/tests/market/
├── conftest.py        # FakeMassiveClient + snapshot/bar fixtures       (new)
├── test_models.py  test_cache.py  test_tickers.py
├── test_simulator.py  test_simulator_source.py
├── test_massive.py    test_contract.py (both sources, one test suite)    (new)
├── test_factory.py    test_stream.py                                      (new)
```

**`pyproject.toml` fix:** move the dev tools from `[project.optional-dependencies]` to a dependency group, so a plain `uv sync` installs pytest and `uv run pytest` uses the project venv rather than a system pytest that can't import `app`:

```toml
[dependency-groups]
dev = ["pytest>=8.3.0", "pytest-asyncio>=0.24.0", "pytest-cov>=5.0.0", "ruff>=0.7.0"]
```

---

## 4. Data Model: `models.py`

`PriceUpdate` is the only type that leaves the market layer. It is frozen, so any thread can hold it safely.

Two baselines, two purposes:
- **`previous_price`** is the price at the *previous update*. It drives the green and red flash (`direction`).
- **`reference_price`** is the baseline for **daily change %** in the watchlist. Massive sets it to the previous session's close. The simulator sets it to the first price of the process run. Because it lives on the server, the daily change survives a page reload, which "change since page load" on the frontend can't do.

```python
# backend/app/market/models.py
"""Data models for market data."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of one ticker's price at a point in time."""

    ticker: str
    price: float  # rounded to cents
    previous_price: float  # price at the previous update (== price on the first update)
    timestamp: float = field(default_factory=time.time)  # Unix seconds
    reference_price: float | None = None  # baseline for "day change" (prev close / session start)

    @property
    def change(self) -> float:
        """Absolute change since the previous update."""
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        """Percent change since the previous update."""
        if not self.previous_price:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        """'up', 'down' or 'flat' versus the previous update (drives the UI flash)."""
        if self.price > self.previous_price:
            return "up"
        if self.price < self.previous_price:
            return "down"
        return "flat"

    @property
    def day_change(self) -> float | None:
        if self.reference_price is None:
            return None
        return round(self.price - self.reference_price, 4)

    @property
    def day_change_percent(self) -> float | None:
        if not self.reference_price:
            return None
        return round((self.price - self.reference_price) / self.reference_price * 100, 4)

    def to_dict(self) -> dict:
        """JSON form used by SSE and REST responses."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
            "reference_price": self.reference_price,
            "day_change": self.day_change,
            "day_change_percent": self.day_change_percent,
        }
```

Example:

```python
>>> PriceUpdate("AAPL", 190.41, 190.38, 1734300000.0, reference_price=189.17).to_dict()
{'ticker': 'AAPL', 'price': 190.41, 'previous_price': 190.38, 'timestamp': 1734300000.0,
 'change': 0.03, 'change_percent': 0.0158, 'direction': 'up',
 'reference_price': 189.17, 'day_change': 1.24, 'day_change_percent': 0.6555}
```

---

## 5. Price Cache: `cache.py`

The latest `PriceUpdate` per ticker, plus a **version counter** so the SSE loop can skip sending when nothing has changed. That matters with Massive, where prices move every 15 s, not every 500 ms.

Fixes compared with the current code:
- `remove()` **bumps the version**, so SSE clients see a removal straight away.
- `timestamp=0.0` is respected (the old `timestamp or time.time()` ignored it); only `None` means "now".
- `version` is read under the lock, which is safe on free-threaded Python.
- Bad prices (`None`, NaN, ≤ 0) are rejected with `ValueError` rather than stored.
- `reference_price` persists across updates unless a source passes a new one.

```python
# backend/app/market/cache.py
"""Thread-safe in-memory price cache."""

from __future__ import annotations

import math
import time
from threading import Lock

from .models import PriceUpdate


class PriceCache:
    """Latest price per ticker. One writer (the active source), many readers.

    Readers: SSE stream, trade execution, portfolio valuation, LLM context.
    """

    def __init__(self) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._lock = Lock()
        self._version = 0  # bumped on every mutation (update or remove)

    def update(
        self,
        ticker: str,
        price: float,
        timestamp: float | None = None,
        reference_price: float | None = None,
    ) -> PriceUpdate:
        """Record a new price and return the stored PriceUpdate.

        previous_price comes from the cached entry (== price on the first update).
        reference_price, if not given, is carried over from the cached entry, or set
        to this price on the first update.
        """
        if price is None or not math.isfinite(price) or price <= 0:
            raise ValueError(f"Invalid price for {ticker}: {price!r}")
        with self._lock:
            prev = self._prices.get(ticker)
            previous_price = prev.price if prev else price
            if reference_price is None:
                reference_price = prev.reference_price if prev else price
            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=round(previous_price, 2),
                timestamp=time.time() if timestamp is None else timestamp,
                reference_price=round(reference_price, 2) if reference_price is not None else None,
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_price(self, ticker: str) -> float | None:
        update = self.get(ticker)
        return update.price if update else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Snapshot copy of every cached price."""
        with self._lock:
            return dict(self._prices)

    def remove(self, ticker: str) -> None:
        """Drop a ticker. Bumps the version so SSE clients learn about the removal."""
        with self._lock:
            if self._prices.pop(ticker, None) is not None:
                self._version += 1

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: object) -> bool:
        with self._lock:
            return ticker in self._prices
```

---

## 6. Ticker Normalisation: `tickers.py`

Massive tickers are **case-sensitive**, and today the simulator treats `"aapl"` and `"AAPL"` as two different stocks. Normalise once at the API boundary, and inside both sources as a second line of defence.

Valid forms: 1–10 characters, starting with a letter; letters, digits, `.` and `-` (e.g. `BRK.B`, `BF-B`).

```python
# backend/app/market/tickers.py
"""Ticker symbol normalisation and validation."""

from __future__ import annotations

import re

_TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


class InvalidTickerError(ValueError):
    """Raised for a symbol that can't be a US equity ticker."""


def normalize_ticker(raw: str) -> str:
    """Return the canonical form of a ticker ('  aapl ' -> 'AAPL') or raise InvalidTickerError."""
    if not isinstance(raw, str):
        raise InvalidTickerError(f"Ticker must be a string, got {type(raw).__name__}")
    ticker = raw.strip().upper()
    if not _TICKER_RE.fullmatch(ticker):
        raise InvalidTickerError(f"Invalid ticker symbol: {raw!r}")
    return ticker


def normalize_tickers(raw: list[str]) -> list[str]:
    """Normalise and de-duplicate, keeping the first-seen order."""
    seen: dict[str, None] = {}
    for t in raw:
        seen.setdefault(normalize_ticker(t), None)
    return list(seen)
```

The API layer turns `InvalidTickerError` into `HTTP 400` (§11.3).

---

## 7. Unified Interface: `interface.py`

```python
# backend/app/market/interface.py
"""Abstract interface for market data sources."""

from __future__ import annotations

from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Contract for market data providers.

    A source pushes prices into a shared PriceCache on its own schedule.
    Consumers never call a source for prices; they read the cache.

    Lifecycle:
        source = create_market_data_source(cache)
        await source.start(["AAPL", "GOOGL"])   # cache is populated when this returns*
        await source.add_ticker("TSLA")
        await source.remove_ticker("GOOGL")     # also removes it from the cache
        await source.stop()                     # idempotent; no cache writes afterwards

    * Massive: populated if the first poll succeeded.
    """

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Prime the cache, then start the background task. Raises RuntimeError if called twice."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel the background task. Safe to call more than once."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Start tracking a ticker (normalised). No-op if already tracked."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker and remove it from the cache. No-op if absent."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Copy of the currently tracked tickers."""

    @abstractmethod
    def describe(self) -> dict:
        """Status for /api/health and the UI badge, e.g. {"source": "simulator", ...}."""
```

### Behavioural contract (both implementations; enforced by `test_contract.py`, §13.6)

| Operation | `SimulatorDataSource` | `MassiveDataSource` |
|---|---|---|
| `start()` returns with the cache primed | ✅ seed prices | ✅ one poll first (empty if it fails) |
| Second `start()` | `RuntimeError` | `RuntimeError` |
| Cadence | `update_interval` (0.5 s) | 15 s snapshot / 900 s EOD |
| `add_ticker()` → price in cache | **immediately** | snapshot mode: next poll, which is **woken early** (≥ `min_poll_gap` after the last poll); EOD mode: immediately if that ticker is in the cached daily bars |
| `remove_ticker()` | gone from sim and cache | gone from list and cache; a poll already in flight **can't resurrect it** |
| Unknown symbol (`ZZZZ`) | invented, deterministic price $50–300 | absent from the response → no cache entry |
| Loop errors | logged, loop continues | logged, loop continues; recorded in `describe()["last_error"]` |
| `stop()` | idempotent | idempotent |

**What this means for callers**
- After `add_ticker()`, `cache.get(t)` may be `None` for up to one poll. `GET /api/watchlist` returns `"price": null`; it never fails.
- Trades **must** reject a ticker that has no cached price (`400 "No price available for X"`). Never fill at a made-up price.

---

## 8. Simulator

### 8.1 Model recap (see `MARKET_SIMULATOR.md` for derivations and calibration)

```
S_i(t+Δt) = S_i(t) · exp((μ_i − σ_i²/2)·Δt + σ_i·√Δt·Z_i),    Z = L·z,  L = cholesky(C),  z ~ N(0, I)
Δt = update_interval × time_scale / (252 · 6.5 · 3600)       # 0.5 s → 8.48e-8 of a trading year
jump: with probability p per ticker per tick, price *= 1 ± U(2%, 5%)
```

Changes compared with the current simulator (none of them changes the public interface):

| Change | Why |
|---|---|
| Inject `rng: np.random.Generator`; every draw (normals, events, signs) uses it | Deterministic tests and E2E runs; no global `np.random` or `random` state |
| **Vectorised** step over numpy arrays | One expression per tick in place of a Python loop |
| `Δt` derived from `update_interval × time_scale` | Changing the interval keeps the volatility right; `SIM_TIME_SCALE=10` livens up demos |
| Unknown tickers get a **deterministic** seed price (CRC32 of the symbol → $50–300) | `PYPL` starts at the same price after every restart |
| More symbols in the sector groups (AMD, PYPL, ...) | Sensible correlation for tickers users add through chat |
| Cholesky failure → independent moves plus a warning | Defensive; can't happen with this block structure (proof in §8.2) |
| Fixed-rate loop (`loop.time()` schedule) | The cadence doesn't drift by the step time |
| Ticker normalisation in `add_ticker`/`remove_ticker` | Same behaviour as Massive |

### 8.2 `seed_prices.py`

```python
# backend/app/market/seed_prices.py
"""Seed prices, GBM parameters and correlation structure for the simulator."""

from __future__ import annotations

import zlib

# Illustrative starting prices for the default watchlist.
SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00,
    "GOOGL": 175.00,
    "MSFT": 420.00,
    "AMZN": 185.00,
    "TSLA": 250.00,
    "NVDA": 800.00,
    "META": 500.00,
    "JPM": 195.00,
    "V": 280.00,
    "NFLX": 600.00,
}

# Annualised volatility (sigma) and drift (mu).
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL": {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},
    "AMZN": {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},
    "NVDA": {"sigma": 0.40, "mu": 0.08},
    "META": {"sigma": 0.30, "mu": 0.05},
    "JPM": {"sigma": 0.18, "mu": 0.04},
    "V": {"sigma": 0.17, "mu": 0.04},
    "NFLX": {"sigma": 0.35, "mu": 0.05},
}
DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Sector groups. Includes common non-default symbols so chat-added tickers correlate sensibly.
CORRELATION_GROUPS: dict[str, frozenset[str]] = {
    "tech": frozenset({"AAPL", "GOOGL", "GOOG", "MSFT", "AMZN", "META", "NVDA", "NFLX",
                       "AMD", "INTC", "ORCL", "CRM", "ADBE", "AVGO", "QCOM", "IBM"}),
    "finance": frozenset({"JPM", "V", "MA", "PYPL", "BAC", "GS", "MS", "WFC", "C", "AXP"}),
}

INTRA_TECH_CORR = 0.6
INTRA_FINANCE_CORR = 0.5
CROSS_GROUP_CORR = 0.3  # cross-sector pairs and unknown tickers
TSLA_CORR = 0.3  # TSLA "does its own thing", checked before the groups

UNKNOWN_PRICE_RANGE = (50.0, 300.0)


def seed_price(ticker: str) -> float:
    """Starting price: the table value, else a deterministic price in UNKNOWN_PRICE_RANGE."""
    if ticker in SEED_PRICES:
        return SEED_PRICES[ticker]
    lo, hi = UNKNOWN_PRICE_RANGE
    cents = zlib.crc32(ticker.encode()) % int((hi - lo) * 100 + 1)
    return lo + cents / 100


def ticker_params(ticker: str) -> dict[str, float]:
    return dict(TICKER_PARAMS.get(ticker, DEFAULT_PARAMS))


def pairwise_correlation(t1: str, t2: str) -> float:
    if t1 == "TSLA" or t2 == "TSLA":
        return TSLA_CORR
    tech, finance = CORRELATION_GROUPS["tech"], CORRELATION_GROUPS["finance"]
    if t1 in tech and t2 in tech:
        return INTRA_TECH_CORR
    if t1 in finance and t2 in finance:
        return INTRA_FINANCE_CORR
    return CROSS_GROUP_CORR
```

**Why `C` is always positive-definite:** write `C = 0.3·J + 0.3·J_tech + 0.2·J_fin + D`, where `J` is all-ones, and `J_tech`, `J_fin` are all-ones on their blocks. `D` is diagonal with 0.4 for tech, 0.5 for finance and 0.7 for the rest. The `J` terms are positive semi-definite, and `D ≻ 0`, so `C ≻ 0` for **any** mix and number of tickers. Its smallest eigenvalue is ≥ 0.4. (TSLA sits outside the tech block in practice because its rule is checked first.)

### 8.3 `simulator.py`

```python
# backend/app/market/simulator.py
"""GBM-based market simulator (default market data source)."""

from __future__ import annotations

import asyncio
import logging
import math

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import pairwise_correlation, seed_price, ticker_params
from .tickers import normalize_ticker, normalize_tickers

logger = logging.getLogger(__name__)

TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800


class GBMSimulator:
    """Correlated geometric Brownian motion with random jump events.

    Pure and synchronous (no asyncio, no I/O), so it is easy to unit-test.
    State lives in arrays aligned with self._tickers (also the Cholesky row order).
    """

    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR  # ~8.48e-8

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
        rng: np.random.Generator | None = None,
    ) -> None:
        self._dt = dt
        self._event_prob = event_probability
        self._rng = rng if rng is not None else np.random.default_rng()
        self._tickers: list[str] = []
        self._prices = np.empty(0)
        self._mu = np.empty(0)
        self._sigma = np.empty(0)
        self._cholesky: np.ndarray | None = None
        for t in tickers:
            self._append(t)
        self._rebuild_cholesky()

    # --- public API ---

    def step(self) -> dict[str, float]:
        """Advance every ticker by one dt. Returns {ticker: price rounded to cents}."""
        n = len(self._tickers)
        if n == 0:
            return {}
        z = self._rng.standard_normal(n)
        if self._cholesky is not None:
            z = self._cholesky @ z
        drift = (self._mu - 0.5 * self._sigma**2) * self._dt
        diffusion = self._sigma * math.sqrt(self._dt) * z
        self._prices *= np.exp(drift + diffusion)

        if self._event_prob > 0:
            hits = self._rng.random(n) < self._event_prob
            if hits.any():
                k = int(hits.sum())
                shocks = self._rng.uniform(0.02, 0.05, k) * self._rng.choice((-1.0, 1.0), k)
                self._prices[hits] *= 1.0 + shocks
                for idx, shock in zip(np.flatnonzero(hits), shocks):
                    logger.debug("Event on %s: %+.1f%%", self._tickers[idx], shock * 100)

        return {t: round(float(p), 2) for t, p in zip(self._tickers, self._prices)}

    def add_ticker(self, ticker: str) -> None:
        if ticker in self._tickers:
            return
        self._append(ticker)
        self._rebuild_cholesky()

    def remove_ticker(self, ticker: str) -> None:
        if ticker not in self._tickers:
            return
        i = self._tickers.index(ticker)
        del self._tickers[i]
        self._prices = np.delete(self._prices, i)
        self._mu = np.delete(self._mu, i)
        self._sigma = np.delete(self._sigma, i)
        self._rebuild_cholesky()

    def get_price(self, ticker: str) -> float | None:
        if ticker not in self._tickers:
            return None
        return float(self._prices[self._tickers.index(ticker)])

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- internals ---

    def _append(self, ticker: str) -> None:
        if ticker in self._tickers:
            return
        params = ticker_params(ticker)
        self._tickers.append(ticker)
        self._prices = np.append(self._prices, seed_price(ticker))
        self._mu = np.append(self._mu, params["mu"])
        self._sigma = np.append(self._sigma, params["sigma"])

    def _rebuild_cholesky(self) -> None:
        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None
            return
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                corr[i, j] = corr[j, i] = pairwise_correlation(self._tickers[i], self._tickers[j])
        try:
            self._cholesky = np.linalg.cholesky(corr)
        except np.linalg.LinAlgError:
            logger.warning("Correlation matrix not positive-definite; using independent moves")
            self._cholesky = None


class SimulatorDataSource(MarketDataSource):
    """Async adapter: steps a GBMSimulator every `update_interval` and writes the cache."""

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
        time_scale: float = 1.0,
        rng: np.random.Generator | None = None,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._time_scale = time_scale
        self._rng = rng
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    async def start(self, tickers: list[str]) -> None:
        if self._sim is not None:
            raise RuntimeError("SimulatorDataSource already started")
        self._sim = GBMSimulator(
            tickers=normalize_tickers(tickers),
            dt=self._interval * self._time_scale / TRADING_SECONDS_PER_YEAR,
            event_probability=self._event_prob,
            rng=self._rng,
        )
        for t in self._sim.get_tickers():
            self._cache.update(t, self._sim.get_price(t))
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")
        logger.info("Simulator started: %d tickers, %.2fs interval, x%.1f time scale",
                    len(self._sim.get_tickers()), self._interval, self._time_scale)

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        sim = self._require_started()
        if ticker in sim.get_tickers():
            return
        sim.add_ticker(ticker)
        self._cache.update(ticker, sim.get_price(ticker))  # priced immediately
        logger.info("Simulator: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if self._sim:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    def describe(self) -> dict:
        return {
            "source": "simulator",
            "mode": "gbm",
            "interval": self._interval,
            "time_scale": self._time_scale,
            "tickers": len(self.get_tickers()),
            "running": bool(self._task and not self._task.done()),
        }

    def _require_started(self) -> GBMSimulator:
        if self._sim is None:
            raise RuntimeError("SimulatorDataSource not started")
        return self._sim

    async def _run_loop(self) -> None:
        loop = asyncio.get_running_loop()
        next_tick = loop.time()
        while True:
            try:
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker, price)
            except Exception:
                logger.exception("Simulator step failed")
            next_tick += self._interval
            await asyncio.sleep(max(0.0, next_tick - loop.time()))
```

Concurrency note: `step()` and the cache writes run with no `await` between them. `add_ticker` and `remove_ticker` also run on the loop, so they can't interleave with a step, and no lock is needed around the simulator's arrays.

---

## 9. Massive Client: `massive_client.py`

### 9.1 Design

**Two modes**, because a free key can't call snapshots (`MASSIVE_API.md` §2):

| Mode | Endpoint (1 call per cycle) | Plans | Default interval | Price | `reference_price` |
|---|---|---|---|---|---|
| `snapshot` (start here) | `get_snapshot_all("stocks", tickers=[...])` | Starter+ | 15 s | best of `last_trade` → `min` → `day` → `prev_day` (§9.2) | `prev_day.close` |
| `eod` | `get_grouped_daily_aggs(date)` walked back to the latest trading day | all, including free | 900 s | latest daily close | the trading day before's close |

- **Switch:** the first `BadResponse` whose JSON body has `"status": "NOT_AUTHORIZED"` moves the source to `eod` for the rest of the process, logged at WARNING, and the EOD poll runs straight away. EOD prices are static, so the UI won't flash. That is the honest result on a free plan.
- **Timestamps:** `last_trade.sip_timestamp` and `updated` are **nanoseconds** (`/ 1e9`); `min.timestamp` and aggregate `timestamp` are **milliseconds** (`/ 1e3`). This fixes the production bug where `last_trade.timestamp` doesn't exist.
- **Ghost guard:** the HTTP call runs in a thread with a *copy* of the ticker list. When the result comes back, entries for tickers removed meanwhile are dropped, so a removed ticker can't be written back into the cache.
- **Early wake:** `add_ticker` in snapshot mode sets an `asyncio.Event` so the next poll runs soon, but never sooner than `min_poll_gap` after the previous one.
- **EOD caching:** daily bars for the whole market are cached by date. Past dates never change, so walking back over a weekend costs API calls only once. `add_ticker` in EOD mode is answered from that cache with no API call. Empty results for today and yesterday are not cached, because they may still fill in.
- **Testability:** the `client` and `today` arguments let tests inject a fake (§13.1); `RESTClient` is created only when no client is passed.

### 9.2 Code

```python
# backend/app/market/massive_client.py
"""Massive (formerly Polygon.io) REST poller: real market data when MASSIVE_API_KEY is set."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, NamedTuple

from .cache import PriceCache
from .interface import MarketDataSource
from .tickers import normalize_ticker, normalize_tickers

logger = logging.getLogger(__name__)

SNAPSHOT_MODE = "snapshot"
EOD_MODE = "eod"


class Quote(NamedTuple):
    price: float
    timestamp: float | None  # Unix seconds; None -> cache uses time.time()
    reference: float | None  # previous close, for day change


def _seconds(value: int | float | None, divisor: float) -> float | None:
    if not value:
        return None
    return value / divisor


def extract_snapshot_quote(snap: Any) -> Quote | None:
    """Best available price from a TickerSnapshot (every field may be missing).

    Order: last trade -> latest minute bar -> today's bar -> previous day's close
    (the last one applies just after the daily ~9 PM ET snapshot reset).
    """
    prev_close = snap.prev_day.close if snap.prev_day and snap.prev_day.close else None
    lt = snap.last_trade
    if lt and lt.price:
        ts = _seconds(lt.sip_timestamp, 1e9) or _seconds(snap.updated, 1e9)  # nanoseconds
        return Quote(lt.price, ts, prev_close)
    if snap.min and snap.min.close:
        return Quote(snap.min.close, _seconds(snap.min.timestamp, 1e3), prev_close)  # milliseconds
    if snap.day and snap.day.close:
        return Quote(snap.day.close, _seconds(snap.updated, 1e9), prev_close)
    if prev_close:
        return Quote(prev_close, _seconds(snap.updated, 1e9), prev_close)
    return None


def response_status(exc: Exception) -> str | None:
    """The JSON 'status' of a massive.exceptions.BadResponse body (e.g. 'NOT_AUTHORIZED')."""
    try:
        body = json.loads(str(exc))
    except (TypeError, ValueError):
        return None
    return body.get("status") if isinstance(body, dict) else None


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


class MassiveDataSource(MarketDataSource):
    """Polls Massive for all tracked tickers with one API call per cycle."""

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
        eod_interval: float = 900.0,
        min_poll_gap: float = 2.0,
        eod_lookback_days: int = 7,
        client: Any | None = None,
        today: Callable[[], date] = _utc_today,
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._poll_interval = poll_interval
        self._eod_interval = eod_interval
        self._min_gap = min_poll_gap
        self._lookback = eod_lookback_days
        self._client = client
        self._today = today

        self._mode = SNAPSHOT_MODE
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._started = False
        self._wake = asyncio.Event()
        self._last_poll_at = float("-inf")  # loop.time() of the last poll start
        self._last_success: float | None = None  # wall clock
        self._last_error: str | None = None

        # EOD state: {day: {ticker: (close, ts_seconds)}}; latest full-market quotes
        self._daily_bars: dict[date, dict[str, tuple[float, float | None]]] = {}
        self._eod_quotes: dict[str, Quote] = {}

    # --- MarketDataSource ---

    async def start(self, tickers: list[str]) -> None:
        if self._started:
            raise RuntimeError("MassiveDataSource already started")
        self._started = True
        if self._client is None:
            from massive import RESTClient  # imported lazily: only needed with a key

            self._client = RESTClient(api_key=self._api_key)
        self._tickers = normalize_tickers(tickers)
        await self._poll_once()  # prime the cache before the app serves requests
        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info("Massive poller started: %d tickers, mode=%s", len(self._tickers), self._mode)

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if ticker in self._tickers:
            return
        self._tickers.append(ticker)
        if self._mode == EOD_MODE and ticker in self._eod_quotes:
            self._write(ticker, self._eod_quotes[ticker])  # answered from cached bars
        else:
            self._wake.set()  # poll soon (respecting min_poll_gap)
        logger.info("Massive: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    def describe(self) -> dict:
        return {
            "source": "massive",
            "mode": self._mode,
            "interval": self._current_interval(),
            "tickers": len(self._tickers),
            "running": bool(self._task and not self._task.done()),
            "last_success": self._last_success,
            "last_error": self._last_error,
        }

    # --- polling ---

    def _current_interval(self) -> float:
        return self._poll_interval if self._mode == SNAPSHOT_MODE else self._eod_interval

    async def _poll_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self._current_interval())
            except TimeoutError:
                pass
            self._wake.clear()
            gap = self._last_poll_at + self._min_gap - loop.time()
            if gap > 0:
                await asyncio.sleep(gap)
            await self._poll_once()

    async def _poll_once(self) -> None:
        """One poll cycle. Never raises (except CancelledError)."""
        tickers = list(self._tickers)  # copy handed to the worker thread
        if not tickers:
            return
        self._last_poll_at = asyncio.get_running_loop().time()
        mode = self._mode
        try:
            if mode == SNAPSHOT_MODE:
                quotes = await asyncio.to_thread(self._fetch_snapshots, tickers)
            else:
                quotes = await asyncio.to_thread(self._fetch_eod)
        except Exception as exc:  # BadResponse, urllib3 errors, ...
            if mode == SNAPSHOT_MODE and response_status(exc) == "NOT_AUTHORIZED":
                logger.warning("Massive plan has no snapshot access; using end-of-day prices")
                self._mode = EOD_MODE
                await self._poll_once()
                return
            self._last_error = f"{type(exc).__name__}: {exc}"[:300]
            logger.error("Massive poll failed (%s mode): %s", mode, self._last_error)
            return
        self._apply(quotes)

    def _apply(self, quotes: dict[str, Quote]) -> None:
        active = set(self._tickers)  # ghost guard: ignore tickers removed during the fetch
        written = 0
        for ticker, quote in quotes.items():
            if ticker in active:
                self._write(ticker, quote)
                written += 1
        self._last_success = time.time()
        self._last_error = None
        logger.debug("Massive poll (%s): %d/%d tickers", self._mode, written, len(active))

    def _write(self, ticker: str, quote: Quote) -> None:
        try:
            self._cache.update(ticker, quote.price, quote.timestamp, quote.reference)
        except ValueError as exc:
            logger.warning("Skipping bad quote for %s: %s", ticker, exc)

    # --- blocking fetchers (run in a worker thread; must not touch the cache) ---

    def _fetch_snapshots(self, tickers: list[str]) -> dict[str, Quote]:
        snaps = self._client.get_snapshot_all("stocks", tickers=tickers)
        out: dict[str, Quote] = {}
        for snap in snaps:
            quote = extract_snapshot_quote(snap)
            if snap.ticker and quote:
                out[snap.ticker] = quote
        missing = set(tickers) - out.keys()
        if missing:
            logger.debug("Massive: no data for %s", sorted(missing))
        return out

    def _fetch_eod(self) -> dict[str, Quote]:
        """Latest two trading days of full-market daily bars -> {ticker: Quote}."""
        today = self._today()
        found: list[dict[str, tuple[float, float | None]]] = []
        for back in range(self._lookback + 1):
            day = today - timedelta(days=back)
            bars = self._daily_bars.get(day)
            if bars is None:
                bars = self._fetch_grouped(day)
                if bars or back >= 2:  # empty today/yesterday may still fill in
                    self._daily_bars[day] = bars
            if bars:
                found.append(bars)
                if len(found) == 2:
                    break
        for old in sorted(self._daily_bars)[: -(self._lookback + 2)]:
            del self._daily_bars[old]  # keep the cache bounded
        if not found:
            return {}
        latest, previous = found[0], (found[1] if len(found) > 1 else {})
        self._eod_quotes = {
            t: Quote(close, ts, previous.get(t, (None, None))[0]) for t, (close, ts) in latest.items()
        }
        return self._eod_quotes

    def _fetch_grouped(self, day: date) -> dict[str, tuple[float, float | None]]:
        bars = self._client.get_grouped_daily_aggs(date=day.isoformat(), adjusted=True)
        return {b.ticker: (b.close, _seconds(b.timestamp, 1e3)) for b in bars if b.ticker and b.close}
```

### 9.3 Request budget

| Mode | Steady state | Startup or day roll-over |
|---|---|---|
| snapshot @ 15 s | 4 req/min | 1 |
| eod @ 900 s | ≤ 2 req/15 min (today and yesterday until they fill in) | ≤ `eod_lookback_days + 1` once; a long weekend is about 5 |

A free key is limited to 5 req/min. The 403 that triggers the switch costs one call, and the EOD walk-back on a long weekend can come close to the limit once. A `429` then just fails that cycle, and the date cache means the next cycle continues where it stopped.

---

## 10. Factory, SSE and Package Exports

### 10.1 `factory.py`

```python
# backend/app/market/factory.py
"""Select the market data source from environment variables."""

from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource
from .simulator import SimulatorDataSource

logger = logging.getLogger(__name__)


def _env_float(name: str, default: float, minimum: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        logger.warning("Ignoring %s=%r (not a number); using %s", name, raw, default)
        return default
    if value < minimum:
        logger.warning("%s=%s below minimum %s; using %s", name, value, minimum, minimum)
        return minimum
    return value


def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """Return an unstarted source. The caller must `await source.start(tickers)`.

    MASSIVE_API_KEY non-blank -> MassiveDataSource, else SimulatorDataSource.
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        from .massive_client import MassiveDataSource

        interval = _env_float("MASSIVE_POLL_INTERVAL", 15.0, minimum=2.0)
        logger.info("Market data source: Massive API (poll every %.1fs)", interval)
        return MassiveDataSource(api_key=api_key, price_cache=price_cache, poll_interval=interval)

    logger.info("Market data source: GBM simulator")
    return SimulatorDataSource(
        price_cache=price_cache,
        time_scale=_env_float("SIM_TIME_SCALE", 1.0, minimum=0.0),
        event_probability=_env_float("SIM_EVENT_PROBABILITY", 0.001, minimum=0.0),
    )
```

### 10.2 `stream.py`

Changes compared with the current code: the router is created **inside** the factory (calling it twice no longer registers the route twice); a `: ping` comment is sent every 15 s when nothing has changed, so proxies don't drop an idle connection; an update is sent even when the map is **empty** (after removals); `CancelledError` is no longer swallowed; and the generator takes an `is_disconnected` callable, so it can be tested without an ASGI server.

```python
# backend/app/market/stream.py
"""SSE endpoint: GET /api/stream/prices."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

logger = logging.getLogger(__name__)

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",  # disable proxy buffering (nginx)
}


def create_stream_router(
    price_cache: PriceCache, *, interval: float = 0.5, heartbeat: float = 15.0
) -> APIRouter:
    """Build a fresh router bound to `price_cache` (safe to call more than once)."""
    router = APIRouter(prefix="/api/stream", tags=["streaming"])

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            price_event_stream(price_cache, request.is_disconnected, interval, heartbeat),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    return router


async def price_event_stream(
    price_cache: PriceCache,
    is_disconnected: Callable[[], Awaitable[bool]],
    interval: float = 0.5,
    heartbeat: float = 15.0,
) -> AsyncIterator[str]:
    """Yield SSE frames: the whole price map whenever the cache version changes."""
    loop = asyncio.get_running_loop()
    yield "retry: 1000\n\n"  # EventSource reconnects after 1 s
    last_version = -1
    last_sent = loop.time()
    try:
        while not await is_disconnected():
            version = price_cache.version
            if version != last_version:
                last_version = version
                data = {t: u.to_dict() for t, u in price_cache.get_all().items()}
                yield f"data: {json.dumps(data, separators=(',', ':'))}\n\n"
                last_sent = loop.time()
            elif loop.time() - last_sent >= heartbeat:
                yield ": ping\n\n"
                last_sent = loop.time()
            await asyncio.sleep(interval)
    finally:
        logger.debug("SSE stream closed")
```

### 10.3 `__init__.py`

```python
# backend/app/market/__init__.py
"""Market data subsystem. Other backend modules import only from here."""

from .cache import PriceCache
from .factory import create_market_data_source
from .interface import MarketDataSource
from .models import PriceUpdate
from .stream import create_stream_router
from .tickers import InvalidTickerError, normalize_ticker

__all__ = [
    "InvalidTickerError",
    "MarketDataSource",
    "PriceCache",
    "PriceUpdate",
    "create_market_data_source",
    "create_stream_router",
    "normalize_ticker",
]
```

---

## 11. Integration with the Rest of the Backend

*Illustrative: the `app.db` helpers named here belong to the backend agent's DB layer.*

### 11.1 App factory and lifespan

```python
# backend/app/main.py
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.db import get_connection, init_db, tracked_tickers
from app.market import PriceCache, create_market_data_source, create_stream_router


def create_app() -> FastAPI:
    cache = PriceCache()
    source = create_market_data_source(cache)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db()  # lazy schema + seed (PLAN.md §7)
        with get_connection() as conn:
            await source.start(tracked_tickers(conn))  # watchlist ∪ open positions
        try:
            yield
        finally:
            await source.stop()

    app = FastAPI(lifespan=lifespan)
    app.state.price_cache = cache
    app.state.market = source
    app.include_router(create_stream_router(cache))
    # app.include_router(portfolio_router); app.include_router(watchlist_router); ...
    # static files mounted last: app.mount("/", StaticFiles(directory="static", html=True))
    return app


app = create_app()
```

```python
# backend/app/db/queries.py (excerpt)
def tracked_tickers(conn, user_id: str = "default") -> list[str]:
    """Everything the market source should price: watchlist ∪ open positions."""
    rows = conn.execute(
        """SELECT ticker FROM watchlist WHERE user_id = ?
           UNION
           SELECT ticker FROM positions WHERE user_id = ? AND quantity > 0""",
        (user_id, user_id),
    ).fetchall()
    return [r[0] for r in rows]
```

Dependency helpers:

```python
# backend/app/deps.py
from fastapi import Request
from app.market import MarketDataSource, PriceCache

def get_price_cache(request: Request) -> PriceCache:
    return request.app.state.price_cache

def get_market(request: Request) -> MarketDataSource:
    return request.app.state.market
```

### 11.2 Keeping the tracked set right

**Rule: tracked set = watchlist ∪ open positions.** If a user removes a held ticker from the watchlist, portfolio valuation still needs its price. If they trade a ticker that isn't on the watchlist (for example through chat), it has to be priced first.

```python
# backend/app/services/tracking.py
from app.db import tracked_tickers
from app.market import MarketDataSource

async def sync_ticker(market: MarketDataSource, conn, ticker: str) -> None:
    """Call after any watchlist or position change affecting `ticker`."""
    if ticker in tracked_tickers(conn):
        await market.add_ticker(ticker)  # no-op if already tracked
    else:
        await market.remove_ticker(ticker)  # also clears it from the cache
```

### 11.3 Watchlist routes

```python
# backend/app/routes/watchlist.py (excerpt)
from fastapi import APIRouter, Depends, HTTPException
from app.market import InvalidTickerError, normalize_ticker

router = APIRouter(prefix="/api/watchlist")

@router.get("")
async def get_watchlist(conn=Depends(get_db), cache=Depends(get_price_cache)):
    items = []
    for ticker in list_watchlist(conn):
        update = cache.get(ticker)
        items.append({"ticker": ticker, **(update.to_dict() if update else {"price": None})})
    return {"tickers": items}

@router.post("", status_code=201)
async def add(body: AddTicker, conn=Depends(get_db), market=Depends(get_market)):
    try:
        ticker = normalize_ticker(body.ticker)
    except InvalidTickerError as e:
        raise HTTPException(400, str(e))
    insert_watchlist(conn, ticker)  # 409 if already present
    await sync_ticker(market, conn, ticker)
    return {"ticker": ticker}

@router.delete("/{ticker}", status_code=204)
async def remove(ticker: str, conn=Depends(get_db), market=Depends(get_market)):
    ticker = normalize_ticker(ticker)
    delete_watchlist(conn, ticker)
    await sync_ticker(market, conn, ticker)  # keeps pricing it if still held
```

### 11.4 Trade execution

```python
# backend/app/services/trading.py (excerpt)
async def execute_trade(conn, market, cache, ticker: str, side: str, quantity: float) -> dict:
    ticker = normalize_ticker(ticker)
    if ticker not in market.get_tickers():
        await market.add_ticker(ticker)  # simulator: priced now; Massive: next poll
    update = cache.get(ticker)
    if update is None:
        raise TradeError(f"No price available for {ticker}")  # -> HTTP 400 / chat error
    fill_price = update.price
    # ... validate cash or shares, write trades/positions, record a portfolio snapshot ...
    await sync_ticker(market, conn, ticker)  # e.g. stop pricing after a full sell-off
    return {"ticker": ticker, "side": side, "quantity": quantity, "price": fill_price}
```

### 11.5 Portfolio valuation, LLM context, health

```python
prices = cache.get_all()  # one consistent snapshot per request
market_value = sum(p.quantity * prices[p.ticker].price for p in positions if p.ticker in prices)

@app.get("/api/health")
async def health(request: Request):
    return {"status": "ok", "market": request.app.state.market.describe()}
# -> {"status":"ok","market":{"source":"massive","mode":"eod","interval":900.0,"tickers":10,...}}
```

The header can show a small source badge from `describe()`: **SIM**, **LIVE** (Massive snapshot) or **EOD**.

---

## 12. Frontend Contract (SSE Wire Format)

```
retry: 1000

data: {"AAPL":{"ticker":"AAPL","price":190.41,"previous_price":190.38,"timestamp":1734300000.12,"change":0.03,"change_percent":0.0158,"direction":"up","reference_price":190.0,"day_change":0.41,"day_change_percent":0.2158},"MSFT":{...}}

: ping
```

- Each `data:` event is the **complete** map of tracked tickers. A ticker that is missing has been removed.
- It is sent when the cache changes (about every 500 ms with the simulator, about every 15 s with Massive snapshots). `: ping` comment lines arrive every 15 s otherwise; `EventSource` ignores them.

```ts
// frontend: lib/usePriceStream.ts (sketch)
const es = new EventSource("/api/stream/prices");
es.onopen = () => setStatus("connected");
es.onerror = () => setStatus(es.readyState === EventSource.CLOSED ? "disconnected" : "reconnecting");
es.onmessage = (e) => {
  const map: Record<string, PriceUpdate> = JSON.parse(e.data);
  setPrices(map); // replace: drops removed tickers
  for (const u of Object.values(map)) appendSparkline(u.ticker, u.timestamp, u.price);
  // flash: compare u.price with the previously rendered price, or use u.direction
};
```

With Massive, the same update can arrive again with the same `timestamp` (another ticker changed). Append a sparkline point only when the ticker's `timestamp` has advanced.

---

## 13. Tests

Run them with `cd backend && uv run pytest tests/market -q`. pytest-asyncio is in `auto` mode, so async tests need no decorator.

### 13.1 Shared fixtures: real Massive models, not `MagicMock`

The current tests build snapshots with `MagicMock`, which accepts any attribute name. That is how the `last_trade.timestamp` bug got through. These fixtures build **real** `TickerSnapshot` and `GroupedDailyAgg` objects from JSON in the API's wire format.

```python
# backend/tests/market/conftest.py
"""Shared fixtures: a fake Massive client returning real model objects."""

from __future__ import annotations

import json

import pytest
from massive.exceptions import BadResponse
from massive.rest.models import GroupedDailyAgg, TickerSnapshot

NS = 1_000_000_000


def snapshot_json(ticker: str, price: float | None = None, *, prev_close: float | None = 100.0,
                  minute_close: float | None = None, day_close: float | None = None,
                  ts_ns: int = 1_734_300_000 * NS) -> dict:
    d: dict = {"ticker": ticker, "updated": ts_ns}
    if price is not None:
        d["lastTrade"] = {"p": price, "s": 100, "t": ts_ns}
    if minute_close is not None:
        d["min"] = {"c": minute_close, "t": 1_734_299_940_000}
    if day_close is not None:
        d["day"] = {"c": day_close}
    if prev_close is not None:
        d["prevDay"] = {"c": prev_close}
    return d


def not_authorized() -> BadResponse:
    return BadResponse(json.dumps({"status": "NOT_AUTHORIZED", "message": "upgrade your plan"}))


class FakeMassiveClient:
    """Stands in for massive.RESTClient. Snapshot and grouped-daily data are configurable."""

    def __init__(self, prices: dict[str, float] | None = None,
                 grouped: dict[str, dict[str, float]] | None = None,
                 snapshot_error: Exception | None = None) -> None:
        self.prices = dict(prices or {})  # ticker -> last trade price
        self.grouped = grouped or {}  # "YYYY-MM-DD" -> {ticker: close}
        self.snapshot_error = snapshot_error
        self.calls: list[tuple] = []

    def get_snapshot_all(self, market_type, tickers=None, **kwargs):
        self.calls.append(("snapshot", tuple(tickers or ())))
        if self.snapshot_error:
            raise self.snapshot_error
        return [TickerSnapshot.from_dict(snapshot_json(t, p))
                for t, p in self.prices.items() if t in (tickers or ())]

    def get_grouped_daily_aggs(self, date, adjusted=None, **kwargs):
        self.calls.append(("grouped", str(date)))
        return [GroupedDailyAgg.from_dict({"T": t, "c": c, "t": 1_734_300_000_000})
                for t, c in self.grouped.get(str(date), {}).items()]


@pytest.fixture
def fake_client() -> FakeMassiveClient:
    return FakeMassiveClient(prices={"AAPL": 190.5, "MSFT": 420.25, "NEWCO": 12.34})
```

### 13.2 Models and cache

```python
# backend/tests/market/test_cache.py
import math

import pytest

from app.market import PriceCache, PriceUpdate


def test_first_update_is_flat_and_sets_reference():
    c = PriceCache()
    u = c.update("AAPL", 190.0)
    assert (u.previous_price, u.direction, u.reference_price) == (190.0, "flat", 190.0)


def test_direction_change_and_reference_carry_over():
    c = PriceCache()
    c.update("AAPL", 190.0)
    u = c.update("AAPL", 190.5)
    assert u.direction == "up" and u.change == 0.5 and u.reference_price == 190.0
    assert u.day_change_percent == pytest.approx(0.2632, abs=1e-4)


def test_explicit_reference_price_overrides():
    c = PriceCache()
    u = c.update("AAPL", 190.0, reference_price=189.17)
    assert u.day_change == pytest.approx(0.83)


def test_zero_timestamp_is_respected():
    assert PriceCache().update("AAPL", 1.0, timestamp=0.0).timestamp == 0.0


@pytest.mark.parametrize("bad", [0, -1.0, math.nan, math.inf, None])
def test_rejects_bad_prices(bad):
    with pytest.raises(ValueError):
        PriceCache().update("AAPL", bad)


def test_remove_bumps_version_only_when_present():
    c = PriceCache()
    c.update("AAPL", 190.0)
    v = c.version
    c.remove("AAPL")
    assert c.version == v + 1 and "AAPL" not in c
    c.remove("AAPL")
    assert c.version == v + 1


def test_to_dict_shape():
    d = PriceUpdate("AAPL", 190.41, 190.38, 1.0, 189.17).to_dict()
    assert set(d) == {"ticker", "price", "previous_price", "timestamp", "change", "change_percent",
                      "direction", "reference_price", "day_change", "day_change_percent"}
```

### 13.3 Ticker normalisation

```python
# backend/tests/market/test_tickers.py
import pytest

from app.market import InvalidTickerError, normalize_ticker
from app.market.tickers import normalize_tickers


@pytest.mark.parametrize("raw,expected", [(" aapl ", "AAPL"), ("brk.b", "BRK.B"), ("bf-b", "BF-B")])
def test_normalize(raw, expected):
    assert normalize_ticker(raw) == expected


@pytest.mark.parametrize("raw", ["", "  ", "1ABC", "AAPL$", "TOOLONGTICKER", None])
def test_invalid(raw):
    with pytest.raises(InvalidTickerError):
        normalize_ticker(raw)


def test_dedupe_keeps_order():
    assert normalize_tickers(["msft", "AAPL", "MSFT"]) == ["MSFT", "AAPL"]
```

### 13.4 Simulator maths

```python
# backend/tests/market/test_simulator.py
import math

import numpy as np
import pytest

from app.market.seed_prices import SEED_PRICES, pairwise_correlation, seed_price
from app.market.simulator import GBMSimulator

DEFAULT = list(SEED_PRICES)


def test_deterministic_with_injected_rng():
    a = GBMSimulator(DEFAULT, rng=np.random.default_rng(7))
    b = GBMSimulator(DEFAULT, rng=np.random.default_rng(7))
    assert [a.step() for _ in range(50)] == [b.step() for _ in range(50)]


def test_step_returns_all_positive_rounded():
    sim = GBMSimulator(DEFAULT, rng=np.random.default_rng(1))
    out = sim.step()
    assert set(out) == set(DEFAULT)
    assert all(p > 0 and round(p, 2) == p for p in out.values())


def test_empty_and_single():
    assert GBMSimulator([]).step() == {}
    assert set(GBMSimulator(["AAPL"]).step()) == {"AAPL"}


def test_add_remove_keeps_arrays_aligned():
    sim = GBMSimulator(["AAPL", "MSFT"], rng=np.random.default_rng(0))
    sim.add_ticker("PYPL")
    sim.add_ticker("PYPL")
    sim.remove_ticker("AAPL")
    sim.remove_ticker("NOPE")
    assert sim.get_tickers() == ["MSFT", "PYPL"]
    assert sim._cholesky.shape == (2, 2)
    assert set(sim.step()) == {"MSFT", "PYPL"}


def test_unknown_seed_is_deterministic_and_in_range():
    assert seed_price("ZZZZ") == seed_price("ZZZZ")
    assert 50.0 <= seed_price("ZZZZ") <= 300.0
    assert seed_price("AAPL") == 190.0


def test_correlation_rules():
    assert pairwise_correlation("AAPL", "MSFT") == 0.6
    assert pairwise_correlation("JPM", "PYPL") == 0.5
    assert pairwise_correlation("TSLA", "NVDA") == 0.3
    assert pairwise_correlation("AAPL", "JPM") == 0.3


def test_large_mixed_universe_factorises():
    tickers = DEFAULT + ["AMD", "INTC", "PYPL", "GS"] + [f"X{i}" for i in range(40)]
    sim = GBMSimulator(tickers)
    assert sim._cholesky is not None and sim._cholesky.shape == (54, 54)


def test_empirical_correlation_and_volatility():
    sim = GBMSimulator(["AAPL", "MSFT", "JPM"], event_probability=0.0, rng=np.random.default_rng(42))
    raw = []
    for _ in range(20_000):
        sim.step()
        raw.append([sim.get_price(t) for t in ("AAPL", "MSFT", "JPM")])
    r = np.diff(np.log(np.array(raw)), axis=0)
    corr = np.corrcoef(r.T)
    assert corr[0, 1] == pytest.approx(0.6, abs=0.05)  # tech-tech
    assert corr[0, 2] == pytest.approx(0.3, abs=0.05)  # cross-sector
    assert r[:, 0].std() == pytest.approx(0.22 * math.sqrt(GBMSimulator.DEFAULT_DT), rel=0.05)


def test_events_fire_with_probability_one():
    sim = GBMSimulator(["AAPL"], event_probability=1.0, rng=np.random.default_rng(3))
    before = sim.get_price("AAPL")
    sim.step()
    move = abs(sim.get_price("AAPL") / before - 1)
    assert 0.019 < move < 0.051
```

### 13.5 Massive specifics

```python
# backend/tests/market/test_massive.py
from datetime import date

from massive.rest.models import TickerSnapshot

from app.market import PriceCache
from app.market.massive_client import (
    EOD_MODE,
    MassiveDataSource,
    extract_snapshot_quote,
    response_status,
)

from .conftest import FakeMassiveClient, not_authorized, snapshot_json


def test_extract_prefers_last_trade_and_converts_nanoseconds():
    q = extract_snapshot_quote(TickerSnapshot.from_dict(snapshot_json("AAPL", 190.5, prev_close=189.0)))
    assert q.price == 190.5 and q.timestamp == 1_734_300_000.0 and q.reference == 189.0


def test_extract_fallback_order():
    s = TickerSnapshot.from_dict(snapshot_json("A", None, minute_close=10.0, day_close=11.0))
    assert extract_snapshot_quote(s).price == 10.0
    assert extract_snapshot_quote(s).timestamp == 1_734_299_940.0  # milliseconds
    s = TickerSnapshot.from_dict(snapshot_json("A", None, day_close=11.0))
    assert extract_snapshot_quote(s).price == 11.0
    s = TickerSnapshot.from_dict(snapshot_json("A", None, prev_close=9.0))  # after nightly reset
    assert extract_snapshot_quote(s).price == 9.0
    assert extract_snapshot_quote(TickerSnapshot.from_dict({"ticker": "A"})) is None


def test_response_status():
    assert response_status(not_authorized()) == "NOT_AUTHORIZED"
    assert response_status(RuntimeError("boom")) is None


async def test_snapshot_poll_populates_cache(fake_client):
    cache = PriceCache()
    src = MassiveDataSource("k", cache, client=fake_client)
    await src.start(["aapl", "MSFT", "ZZZZ"])
    try:
        assert cache.get("AAPL").price == 190.5
        assert cache.get("AAPL").reference_price == 100.0
        assert cache.get("ZZZZ") is None  # unknown: silently absent
        assert fake_client.calls[0] == ("snapshot", ("AAPL", "MSFT", "ZZZZ"))
    finally:
        await src.stop()


async def test_removed_ticker_is_not_resurrected(fake_client):
    cache = PriceCache()
    src = MassiveDataSource("k", cache, client=fake_client)
    src._tickers = ["AAPL", "MSFT"]
    quotes = src._fetch_snapshots(["AAPL", "MSFT"])  # "in flight" with the old list
    await src.remove_ticker("MSFT")
    src._apply(quotes)
    assert "MSFT" not in cache and "AAPL" in cache


async def test_not_authorized_switches_to_eod():
    client = FakeMassiveClient(
        snapshot_error=not_authorized(),
        grouped={"2026-12-14": {"AAPL": 191.0, "MSFT": 421.0}, "2026-12-11": {"AAPL": 189.0}},
    )
    cache = PriceCache()
    src = MassiveDataSource("k", cache, client=client, today=lambda: date(2026, 12, 16))
    await src.start(["AAPL"])
    try:
        assert src.describe()["mode"] == EOD_MODE
        u = cache.get("AAPL")
        assert (u.price, u.reference_price) == (191.0, 189.0)
        # Adding a ticker in EOD mode is answered from cached bars, with no new call:
        n_calls = len(client.calls)
        await src.add_ticker("msft")
        assert cache.get("MSFT").price == 421.0 and len(client.calls) == n_calls
    finally:
        await src.stop()


async def test_eod_past_dates_are_cached():
    client = FakeMassiveClient(snapshot_error=not_authorized(),
                               grouped={"2026-12-11": {"AAPL": 189.0}, "2026-12-10": {"AAPL": 188.0}})
    src = MassiveDataSource("k", PriceCache(), client=client, today=lambda: date(2026, 12, 14))
    await src.start(["AAPL"])
    first = [c for c in client.calls if c[0] == "grouped"]
    await src._poll_once()
    second = [c for c in client.calls if c[0] == "grouped"][len(first):]
    assert second == [("grouped", "2026-12-14"), ("grouped", "2026-12-13")]  # only today/yesterday
    await src.stop()


async def test_errors_are_recorded_and_cache_kept(fake_client):
    cache = PriceCache()
    src = MassiveDataSource("k", cache, client=fake_client)
    await src.start(["AAPL"])
    fake_client.snapshot_error = RuntimeError("network down")
    await src._poll_once()
    assert cache.get("AAPL").price == 190.5
    assert "network down" in src.describe()["last_error"]
    await src.stop()
```

### 13.6 One contract, both sources

```python
# backend/tests/market/test_contract.py
"""The MARKET_INTERFACE.md behavioural contract, run against both implementations."""

import asyncio

import numpy as np
import pytest

from app.market import PriceCache
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource

from .conftest import FakeMassiveClient


def make_sim(cache):
    return SimulatorDataSource(cache, update_interval=0.02, rng=np.random.default_rng(0))


def make_massive(cache):
    client = FakeMassiveClient(prices={"AAPL": 190.0, "MSFT": 420.0, "NEWCO": 12.0})
    return MassiveDataSource("k", cache, poll_interval=0.05, min_poll_gap=0.0, client=client)


@pytest.fixture(params=[make_sim, make_massive], ids=["simulator", "massive"])
async def source(request):
    cache = PriceCache()
    src = request.param(cache)
    await src.start(["AAPL", "msft"])
    yield src, cache
    await src.stop()


async def wait_for(cond, timeout=2.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


async def test_start_primes_cache(source):
    src, cache = source
    assert {"AAPL", "MSFT"} <= set(cache.get_all())
    assert src.get_tickers() == ["AAPL", "MSFT"]


async def test_second_start_raises(source):
    src, _ = source
    with pytest.raises(RuntimeError):
        await src.start(["AAPL"])


async def test_loop_keeps_updating(source):
    _, cache = source
    v = cache.version
    await wait_for(lambda: cache.version > v)


async def test_add_ticker_gets_priced(source):
    src, cache = source
    await src.add_ticker(" newco ")
    await src.add_ticker("NEWCO")  # no-op
    assert src.get_tickers().count("NEWCO") == 1
    await wait_for(lambda: cache.get("NEWCO") is not None)


async def test_remove_ticker_clears_cache(source):
    src, cache = source
    await src.remove_ticker("msft")
    await src.remove_ticker("MSFT")  # no-op
    assert "MSFT" not in src.get_tickers()
    await asyncio.sleep(0.1)  # further cycles must not bring it back
    assert "MSFT" not in cache


async def test_stop_is_idempotent_and_final(source):
    src, cache = source
    await src.stop()
    await src.stop()
    v = cache.version
    await asyncio.sleep(0.1)
    assert cache.version == v and src.describe()["running"] is False
```

### 13.7 Factory and SSE

```python
# backend/tests/market/test_factory.py
import pytest

from app.market import PriceCache, create_market_data_source
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource


@pytest.mark.parametrize("key", [None, "", "   "])
def test_simulator_without_key(monkeypatch, key):
    if key is None:
        monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    else:
        monkeypatch.setenv("MASSIVE_API_KEY", key)
    assert isinstance(create_market_data_source(PriceCache()), SimulatorDataSource)


def test_massive_with_key_and_interval_floor(monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", "abc")
    monkeypatch.setenv("MASSIVE_POLL_INTERVAL", "0.5")
    src = create_market_data_source(PriceCache())
    assert isinstance(src, MassiveDataSource) and src.describe()["interval"] == 2.0


def test_bad_env_value_falls_back(monkeypatch):
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    monkeypatch.setenv("SIM_TIME_SCALE", "fast")
    assert create_market_data_source(PriceCache()).describe()["time_scale"] == 1.0
```

```python
# backend/tests/market/test_stream.py
import json

from fastapi import FastAPI

from app.market import PriceCache, create_stream_router
from app.market.stream import price_event_stream


def disconnect_after(n: int):
    calls = {"n": 0}

    async def is_disconnected() -> bool:
        calls["n"] += 1
        return calls["n"] > n

    return is_disconnected


async def collect(cache, n_checks, **kw):
    return [f async for f in price_event_stream(cache, disconnect_after(n_checks), **kw)]


async def test_sends_retry_then_full_map():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    frames = await collect(cache, 1, interval=0.0)
    assert frames[0] == "retry: 1000\n\n"
    payload = json.loads(frames[1].removeprefix("data: "))
    assert payload["AAPL"]["price"] == 190.0 and frames[1].endswith("\n\n")


async def test_no_resend_without_change_but_heartbeat():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    frames = await collect(cache, 3, interval=0.0, heartbeat=0.0)
    assert sum(f.startswith("data:") for f in frames) == 1
    assert ": ping\n\n" in frames


async def test_removal_produces_empty_map():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    cache.remove("AAPL")
    frames = await collect(cache, 1, interval=0.0)
    assert frames[1] == "data: {}\n\n"


def test_router_factory_is_not_shared():
    app = FastAPI()
    app.include_router(create_stream_router(PriceCache()))
    r2 = create_stream_router(PriceCache())
    assert len(r2.routes) == 1
    assert [r.path for r in app.routes if r.path.startswith("/api")] == ["/api/stream/prices"]
```

### 13.8 E2E (in `test/`, for completeness)

- With the simulator, set `SIM_EVENT_PROBABILITY=0` for steady charts. The suite then checks that the SSE stream delivers all 10 default tickers within 2 s and that prices change within 5 s.
- SSE resilience: abort the request in Playwright (`page.route` → `abort`), check that the dot turns yellow or red, then unroute and check that it turns green within about 2 s (`retry: 1000`).

---

## 14. Configuration Reference

| Variable | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | empty | Non-blank → Massive; otherwise the simulator |
| `MASSIVE_POLL_INTERVAL` | `15` | Snapshot-mode poll seconds (min 2). Free keys go into EOD mode anyway. |
| `SIM_TIME_SCALE` | `1.0` | Multiplies the simulator's Δt; `10` gives about a 1.7%/hour AAPL move |
| `SIM_EVENT_PROBABILITY` | `0.001` | Jump probability per ticker per tick; `0` for E2E determinism |

| Constructor knob (tests / code only) | Default |
|---|---|
| `SimulatorDataSource(update_interval, rng)` | `0.5`, fresh `default_rng()` |
| `MassiveDataSource(eod_interval, min_poll_gap, eod_lookback_days, client, today)` | `900`, `2`, `7`, real `RESTClient`, UTC today |
| `create_stream_router(interval, heartbeat)` | `0.5`, `15` |

---

## 15. Changes from the Current Code

Implementation checklist for the backend agent. It maps every review finding to its fix in this design.

| # | Finding (current code) | Severity | Fix (section) |
|---|---|---|---|
| 1 | `massive_client.py` reads `snap.last_trade.timestamp` (doesn't exist) and divides by 1000 (the unit is ns). **Every snapshot is skipped, so Massive mode never prices anything.** Tests miss it because of `MagicMock`. | 🔴 critical | `extract_snapshot_quote` uses `sip_timestamp / 1e9` plus a fallback chain (§9.2); tests use real models (§13.1) |
| 2 | Free keys get `403 NOT_AUTHORIZED` on snapshots, so no prices at all | 🔴 high | EOD mode with an automatic switch (§9.1) |
| 3 | `stream.py` registers its route on a module-level router, so each factory call duplicates `/prices` | 🟠 medium | Router created in the factory (§10.2) |
| 4 | A poll in flight writes back a ticker removed meanwhile, leaving a ghost entry that streams forever | 🟠 medium | Ticker list copied for the fetch; results filtered by the live set (§9.2 `_apply`) |
| 5 | `PriceCache.remove()` doesn't bump `version`, so SSE clients see removals late | 🟡 low | Bumps the version (§5); SSE sends an empty map too (§10.2) |
| 6 | Tickers not normalised in the simulator or in Massive `start()` | 🟡 low | `tickers.py` plus normalisation in both sources (§6) |
| 7 | `timestamp or time.time()` treats `0.0` as missing | 🟡 low | `is None` check (§5) |
| 8 | No SSE heartbeat; idle Massive streams can be dropped by proxies | 🟡 low | `: ping` every 15 s (§10.2) |
| 9 | Dev deps are an optional extra, so `uv sync` + `uv run pytest` uses a system pytest | 🟡 low | `[dependency-groups]` (§3) |
| 10 | Global RNG state; random seed for unknown tickers | ⚪ quality | Injected `Generator`; CRC32 seed (§8) |
| 11 | No source status for the UI or health check | ⚪ feature | `describe()` (§7, §11.5) |
| 12 | Held tickers removed from the watchlist stop being priced | 🟠 integration | Tracked set = watchlist ∪ positions (§11.2) |
| 13 | Watchlist has no stable "daily change %" | ⚪ feature | `reference_price` / `day_change_percent` (§4) |

**Order of work:** 1 → 9 → 4/5 → 3 → 6/7/8 → 2 → 10–13. After each step, run `uv run pytest tests/market -q`.
