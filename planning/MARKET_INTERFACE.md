# Market Data Interface: Unified Python API

The design of FinAlly's single market data API. It uses the **Massive API** when `MASSIVE_API_KEY` is set, and the **GBM simulator** otherwise. Every downstream consumer (SSE, trades, portfolio valuation, LLM context) is unaware of which source is running.

> **Status:** implemented in `backend/app/market/`, with 73 unit tests in `backend/tests/market/`. This document is the contract. §8 lists **required fixes** that the 2026-12-16 Massive API research uncovered (see `MASSIVE_API.md`). Sections that describe changes not yet in the code say so.

---

## 1. Design Principles

1. **Push, don't pull.** A data source never returns prices to callers. It runs a background task that writes into a shared `PriceCache`. Everyone reads from the cache. This decouples the source's cadence (500 ms simulator, 15 s Massive) from consumers.
2. **One data type leaves the layer:** `PriceUpdate`.
3. **Selected once at startup** by a factory reading `MASSIVE_API_KEY`. No runtime switching between simulator and Massive.
4. **Never crash the app.** Source failures (network, 401, 429) are logged and retried on the next cycle. The cache keeps the last good price.
5. **asyncio-native lifecycle.** Blocking I/O (the synchronous `massive` client) runs in `asyncio.to_thread`.

```
            ┌─────────────────────────┐
 env ──────▶│ create_market_data_source│
            └────────────┬────────────┘
                         │ returns one of
          ┌──────────────┴──────────────┐
          ▼                             ▼
 SimulatorDataSource              MassiveDataSource
 (GBMSimulator, 0.5 s)            (REST poll, 15 s)
          │   writes                    │   writes
          └──────────────┬──────────────┘
                         ▼
                   PriceCache  (thread-safe, versioned)
          ┌──────────────┼───────────────┬──────────────┐
          ▼              ▼               ▼              ▼
   SSE /api/stream   POST /trade     GET /portfolio   LLM chat context
```

---

## 2. Module Layout

```
backend/app/market/
├── __init__.py        # Public API re-exports (import only from here)
├── models.py          # PriceUpdate
├── cache.py           # PriceCache
├── interface.py       # MarketDataSource (ABC)
├── factory.py         # create_market_data_source()
├── simulator.py       # GBMSimulator + SimulatorDataSource   (see MARKET_SIMULATOR.md)
├── seed_prices.py     # Seed prices, per-ticker params, correlation config
├── massive_client.py  # MassiveDataSource                      (see MASSIVE_API.md)
└── stream.py          # create_stream_router() → GET /api/stream/prices
```

**Public import surface**, the only one other backend modules may use:

```python
from app.market import (
    PriceUpdate, PriceCache, MarketDataSource,
    create_market_data_source, create_stream_router,
)
```

---

## 3. `PriceUpdate`: the Data Model

```python
@dataclass(frozen=True, slots=True)
class PriceUpdate:
    ticker: str
    price: float            # rounded to 2 dp
    previous_price: float   # price at the previous update (== price on first update)
    timestamp: float        # Unix seconds (float)

    @property
    def change(self) -> float: ...           # price - previous_price, 4 dp
    @property
    def change_percent(self) -> float: ...   # % vs previous_price, 4 dp (0 if previous is 0)
    @property
    def direction(self) -> str: ...          # "up" | "down" | "flat"
    def to_dict(self) -> dict: ...           # JSON/SSE form; includes the three derived fields
```

- It is immutable, so it is safe to hand to any thread.
- `previous_price` means the **previous tick**, not the previous close. That is what drives the green and red flash in the UI.
- "Daily change %" in the watchlist is **computed on the frontend** from the first price seen since page load (see PLAN.md §2). An optional `day_open` / `previous_close` field is discussed in §9.

`to_dict()` output, which is the SSE wire format per ticker:

```json
{"ticker": "AAPL", "price": 190.41, "previous_price": 190.38, "timestamp": 1734300000.12,
 "change": 0.03, "change_percent": 0.0158, "direction": "up"}
```

---

## 4. `PriceCache`: the Shared Store

```python
class PriceCache:
    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate
    def get(self, ticker: str) -> PriceUpdate | None
    def get_price(self, ticker: str) -> float | None
    def get_all(self) -> dict[str, PriceUpdate]      # shallow copy snapshot
    def remove(self, ticker: str) -> None
    @property
    def version(self) -> int                          # +1 on every update()
    def __len__(self) -> int
    def __contains__(self, ticker: str) -> bool
```

- **Thread-safety:** one `threading.Lock`. Writers are a single asyncio task. Readers are request handlers. The lock also covers any future thread-pool writer.
- **`update()`** derives `previous_price` from the cached entry, rounds to cents, and bumps `version`. If `timestamp` is falsy it uses `time.time()`.
- **`version`** lets the SSE generator skip sending when nothing has changed. This matters for Massive, where prices change only every 15 s.
- **Single writer per ticker** at any time: the active source. `remove()` is called by the source when a ticker leaves the watchlist.

---

## 5. `MarketDataSource`: the Abstract Interface

```python
class MarketDataSource(ABC):
    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Seed/poll once so the cache is populated, then start the background task. Call once."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel the background task. Idempotent. No cache writes after it returns."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Start tracking a ticker. No-op if present."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker AND remove it from the PriceCache. No-op if absent."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers (copy)."""
```

### Behavioural contract (both implementations must satisfy it)

| Operation | Simulator | Massive |
|---|---|---|
| `start()` returns with cache populated | ✅ seeds the cache from seed prices | ✅ runs one poll before returning (empty if that poll fails) |
| Cadence | 0.5 s | `poll_interval`, default 15 s |
| `add_ticker()` → price available | **immediately** (seeded) | on the **next poll** (≤ interval) |
| `remove_ticker()` | removes from sim and cache | removes from list and cache |
| Unknown ticker (e.g. `ZZZZ`) | invents a price ($50–300) | silently absent from the snapshot → no cache entry |
| Errors in the loop | logged, loop continues | logged, loop continues |

**Consequences for callers**
- After `add_ticker()`, a caller must accept `cache.get(t) is None` for up to one poll interval (Massive). The watchlist API should return the ticker with `price: null` rather than fail.
- **Trades must reject tickers with no cached price** (`HTTP 400 "No price available for X"`). Never fill at a made-up price.

---

## 6. Factory: Source Selection

```python
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    return SimulatorDataSource(price_cache=price_cache)
```

| `MASSIVE_API_KEY` | Source |
|---|---|
| unset, `""`, or whitespace | `SimulatorDataSource` |
| any non-blank value | `MassiveDataSource` |

**Planned optional env vars** (§8.4): `MASSIVE_POLL_INTERVAL` (seconds, default 15).

---

## 7. Integration: How the Rest of the Backend Uses It

### 7.1 App lifespan (owner of the single source instance)

```python
# app/main.py
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.market import PriceCache, create_market_data_source, create_stream_router
from app.db import get_watchlist_tickers   # reads the watchlist table (lazy-inits DB)

@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(get_watchlist_tickers(user_id="default"))
    app.state.price_cache = cache
    app.state.market = source
    try:
        yield
    finally:
        await source.stop()

app = FastAPI(lifespan=lifespan)
# Router creation needs the cache, so either create it inside lifespan (app.include_router
# works there) or create the PriceCache at module level and pass it in here.
```

### 7.2 Consumers

```python
# Watchlist routes: keep the source in sync with the DB
await request.app.state.market.add_ticker(ticker)      # after INSERT succeeds
await request.app.state.market.remove_ticker(ticker)   # after DELETE succeeds
# Do NOT remove a ticker that is still held as a position. The portfolio still needs its price.

# Trade execution
update = request.app.state.price_cache.get(ticker)
if update is None:
    raise HTTPException(400, f"No price available for {ticker}")
fill_price = update.price

# Portfolio valuation / LLM context
prices = request.app.state.price_cache.get_all()
```

> **Tracked set = watchlist ∪ open positions.** PLAN.md streams "all tickers known to the system". If a user removes a held ticker from the watchlist, the source must keep tracking it or portfolio valuation goes stale. The watchlist DELETE handler checks `positions` before calling `remove_ticker`. Similarly, a trade in a ticker not on the watchlist calls `add_ticker` first.

### 7.3 SSE

`GET /api/stream/prices` (in `stream.py`) sends `retry: 1000`. Then every 500 ms, **if `cache.version` changed**, it sends one event with the whole map:

```
data: {"AAPL": {...PriceUpdate.to_dict()...}, "MSFT": {...}, ...}
```

The frontend `EventSource` handler replaces its per-ticker state from this map and appends to sparklines.

---

## 8. Required Fixes and Planned Changes (from the Massive API research)

### 8.1 🔴 Fix: wrong timestamp attribute in `MassiveDataSource` (production bug)

`massive_client.py` reads `snap.last_trade.timestamp / 1000.0`. In `massive==2.2.0`, `LastTrade` has **no** `timestamp` attribute. The trade time is `sip_timestamp`, in **nanoseconds**. With a real key, every snapshot raises `AttributeError`, which the code catches and logs as "Skipping snapshot", so **the cache never receives a Massive price**. The unit tests miss this because they build snapshots with `MagicMock`, which accepts any attribute.

Fix: use the extraction function from `MASSIVE_API.md` §7. It tries `last_trade.price`, then `min.close`, then `day.close`, then `prev_day.close`, and converts nanoseconds to seconds with `/ 1e9`. Tests should build fixtures with the real model: `TickerSnapshot.from_dict({...})`.

```python
def _extract(snap) -> tuple[float, float] | None:
    lt = snap.last_trade
    if lt and lt.price:
        return lt.price, (lt.sip_timestamp or snap.updated or 0) / 1e9
    if snap.min and snap.min.close:
        return snap.min.close, (snap.min.timestamp or 0) / 1e3
    for bar in (snap.day, snap.prev_day):
        if bar and bar.close:
            return bar.close, (snap.updated or 0) / 1e9
    return None
```

### 8.2 🔴 Plan-aware mode: free keys can't use snapshots

Snapshots need Stocks **Starter or above**. A free (Basic) key gets `403 NOT_AUTHORIZED` on every poll, so the app would show no prices at all. `MassiveDataSource` gets two modes:

| Mode | Endpoint | When | Default interval |
|---|---|---|---|
| `snapshot` | `get_snapshot_all("stocks", tickers=...)` | default | 15 s |
| `eod` | `get_grouped_daily_aggs(date)`, walking back to the latest trading day | after the first `BadResponse` whose body has `"status":"NOT_AUTHORIZED"` | 300 s (data changes daily) |

The switch is one-way for the life of the process and is logged at WARNING ("Massive plan has no snapshot access; using end-of-day prices"). In EOD mode, prices are static. The UI won't flash, which is the honest result for a free plan. The README should say: *"for live-moving prices without a paid plan, leave `MASSIVE_API_KEY` empty and use the simulator."*

### 8.3 🟠 Normalise tickers at the boundary

`MassiveDataSource.add_ticker` upper-cases its input, but `SimulatorDataSource` doesn't. Massive tickers are **case-sensitive**. Normalise once in the API layer (`ticker.strip().upper()`, validated against `^[A-Z][A-Z0-9.\-]{0,9}$`) before any call into `app.market`, and make both sources normalise defensively too.

### 8.4 🟡 Configurable poll interval

`MASSIVE_POLL_INTERVAL` env var (float seconds, minimum 2), read by the factory. Default 15 s. That's 4 req/min, which suits Starter and Developer, whose data is 15-min delayed anyway. Advanced users can set 2–5.

### 8.5 🟡 `stream.py` router is module-global

`create_stream_router` registers its route on a module-level `router`. Calling the factory twice, for example from tests, registers the route twice. Create the `APIRouter` inside the factory.

### 8.6 Optional: expose source metadata for `/api/health`

Add `MarketDataSource.describe() -> dict`. For example `{"source": "massive", "mode": "snapshot", "interval": 15.0, "tickers": 10}` or `{"source": "simulator", "interval": 0.5, ...}`. The header could then show "SIM", "LIVE" or "EOD".

---

## 9. Considered and Deferred

| Idea | Decision |
|---|---|
| Massive WebSocket streaming | Deferred. PLAN.md picks REST polling, which works on all tiers. WebSockets need a paid plan and a reconnect manager. |
| `previous_close` / day-change in `PriceUpdate` | Deferred. The frontend computes "change since page load". Massive could provide `prev_day.close`, but the simulator has no real "day". If added, make it `day_open: float | None`, set by both sources at start. |
| Historical bars for the main chart on load | Deferred. Charts build up from SSE (PLAN.md §2). `list_aggs` (MASSIVE_API.md §5.4) is the hook if wanted. |
| Unified v3 snapshot for ticker validation | Recommended later: `list_universal_snapshots(ticker_any_of=[t])` returns `error: "NOT_FOUND"` for bad symbols, which would let `POST /api/watchlist` reject typos when Massive is active. |

---

## 10. Testing the Contract

- **Shared contract tests** parametrised over both implementations (the Massive client gets a fake `RESTClient` that returns real `TickerSnapshot.from_dict(...)` objects). They should assert the §5 table: the cache is filled after `start`, `remove_ticker` clears the cache, `stop` is idempotent, and loop errors don't kill the task.
- **Massive-specific:** nanosecond → second conversion; fallback order when `last_trade` is missing; `NOT_AUTHORIZED` → EOD mode switch; 429/`BadResponse` leaves the cache unchanged.
- **Factory:** blank or whitespace key → simulator; key → Massive (already covered in `test_factory.py`).
