# Massive API Reference (formerly Polygon.io)

How to get **real-time** and **end-of-day (EOD)** US stock prices for **multiple tickers** from the Massive REST API, as used by FinAlly.

> **Researched 2026-12-16.** Sources: the official docs at `massive.com/docs` (the endpoint pages listed under [Sources](#sources)), the Massive knowledge base, the pricing page, and the source of the installed Python client `massive==2.2.0` (`backend/.venv/.../site-packages/massive`). Where the docs and the client disagree or are silent, this document says which one it trusts and why.

---

## 1. Overview

| Item | Value |
|---|---|
| Base URL | `https://api.massive.com`. This is `massive.rest.BASE` in the client. Massive kept the API and keys unchanged in the Polygon.io rebrand, and `polygon.io/pricing` redirects to `massive.com/pricing`. |
| Python package | `massive` (`uv add massive`). FinAlly pins `massive>=1.0.0` and has 2.2.0 installed. |
| Env var | `MASSIVE_API_KEY`. `RESTClient()` reads it automatically. |
| Auth, Python client | Sends an `Authorization: Bearer <key>` header (see `massive/rest/base.py`). |
| Auth, raw HTTP | `?apiKey=<key>` query parameter, or the same Bearer header. |
| Client style | **Synchronous** (urllib3). From asyncio, call it with `asyncio.to_thread(...)`. |
| Get a key | https://massive.com/dashboard/keys |

```python
from massive import RESTClient

client = RESTClient()                      # reads MASSIVE_API_KEY
client = RESTClient(api_key="...")         # or pass it explicitly
client = RESTClient(api_key="...", retries=3, connect_timeout=10.0, read_timeout=10.0)  # defaults shown
```

If no key is found, `RESTClient()` raises `massive.exceptions.AuthError`.

---

## 2. Plans, Data Timeliness and Endpoint Access

**This table drives FinAlly's design.** The free plan does **not** include snapshots, so a free key cannot use the snapshot endpoint that the current poller depends on.

| Stocks plan | Price/mo* | Timeliness | History | Snapshots (v2 full/single, v3 unified) | Last Trade | Last Quote | Aggregates (prev day, grouped daily, open-close, custom bars) |
|---|---|---|---|---|---|---|---|
| **Basic (free)** | $0 | **End of day** | 2 yrs | ❌ | ❌ | ❌ | ✅ |
| **Starter** | ~$29 | 15-min delayed | 5 yrs | ✅ | ❌ | ❌ | ✅ |
| **Developer** | ~$79 | 15-min delayed | 10 yrs | ✅ | ✅ | ❌ | ✅ |
| **Advanced** | $199 | **Real-time** | All (2003-09-10 on) | ✅ | ✅ | ✅ | ✅ |
| Business | custom | Real-time | All | ✅ (plus `fmv`) | Expansion add-on | Expansion add-on | ✅ |

\* Only the Advanced price ($199) appears on the official pricing page. The Basic, Starter and Developer prices come from third-party aggregators and may be out of date.

**Rate limits**
- **Basic (free): 5 requests/minute.** Third-party sources say this consistently; the official pricing page doesn't list call limits.
- **Paid plans:** officially "Unlimited Access", in practice a soft fair-use policy. Staying under about 100 req/s is safe.
- A 429 is a per-asset-class request limit.

**What this means for FinAlly**

| Key on plan | Best multi-ticker endpoint | Sensible poll interval |
|---|---|---|
| Basic (free) | Grouped Daily (§5.1): 1 call returns every US ticker's EOD bar | Every 15–60 s is allowed, but the data changes only once a day |
| Starter / Developer | Full Market Snapshot (§4.1), 15-min delayed | 5–15 s |
| Advanced | Full Market Snapshot (§4.1), real time | 2–5 s |

---

## 3. Market Hours and Snapshot Lifecycle (changed 2026-12-06/07)

The docs describe a new **overnight session** that started on 2026-12-07:

| Session | Time (ET) |
|---|---|
| Overnight | 9:00 PM – 4:00 AM (Sun–Thu nights) |
| Pre-market | 4:00 AM – 9:30 AM |
| Regular | 9:30 AM – 4:00 PM |
| After-hours | 4:00 PM – 8:00 PM |
| Pause | 8:00 PM – 9:00 PM (Mon–Thu) |

- **Snapshot data is cleared daily just before 9:00 PM ET** and refills as exchanges report trades. (The old note, "cleared at 12am EST, repopulates from 4am", is out of date. The Python client's docstrings still say it.)
- Right after the clear, a ticker's snapshot may have **no `lastTrade` and an empty `day`**. Code must fall back to `prevDay.c` (see §7).
- From 2026-12-07, a **daily bar's `t` is 9:00 PM ET on the evening before its date**. Don't derive the calendar date from `t` by naive UTC truncation.

---

## 4. Real-Time Prices for Multiple Tickers

### 4.1 Full Market Snapshot (FinAlly's primary endpoint)

One call returns the latest state of **every requested ticker**.

```
GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,NVDA
```

| Query param | Type | Default | Notes |
|---|---|---|---|
| `tickers` | comma-separated string | `""` = **whole market** (~10k tickers) | **Case-sensitive**: send upper-case. |
| `include_otc` | bool | `false` | Include OTC securities. |

**Plans:** Starter and up (15-min delayed on Starter and Developer, real-time on Advanced).

**Python client**

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType

client = RESTClient()
snapshots = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,      # or "stocks"
    tickers=["AAPL", "MSFT", "NVDA"],           # list or "AAPL,MSFT,NVDA"
)                                               # -> list[TickerSnapshot]

for s in snapshots:
    price = s.last_trade.price if s.last_trade and s.last_trade.price else None
    print(s.ticker, price, s.todays_change_percent, s.prev_day.close if s.prev_day else None)
```

**Raw HTTP**

```bash
curl -s "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT" \
     -H "Authorization: Bearer $MASSIVE_API_KEY" | jq '.tickers[] | {ticker, p: .lastTrade.p}'
```

**Response shape** (one ticker; values are illustrative)

```json
{
  "status": "OK",
  "count": 1,
  "tickers": [{
    "ticker": "AAPL",
    "todaysChange": 1.23,
    "todaysChangePerc": 0.65,
    "updated": 1734300000123456789,
    "day":      {"o": 189.1, "h": 191.0, "l": 188.7, "c": 190.4, "v": 41234567, "vw": 190.02},
    "prevDay":  {"o": 187.9, "h": 189.6, "l": 187.2, "c": 189.17, "v": 52345678, "vw": 188.5},
    "min":      {"o": 190.3, "h": 190.5, "l": 190.2, "c": 190.4, "v": 120345, "vw": 190.38,
                 "av": 41234567, "n": 812, "t": 1734300000000},
    "lastTrade":{"p": 190.41, "s": 100, "x": 4, "i": "52983525034", "c": [14, 41],
                 "t": 1734300000123456789},
    "lastQuote":{"p": 190.40, "s": 3, "P": 190.42, "S": 5, "t": 1734300000120000000}
  }]
}
```

**Field mapping**: JSON key → Python attribute on `TickerSnapshot`

| JSON | Python (`massive==2.2.0`) | Meaning | Unit |
|---|---|---|---|
| `ticker` | `s.ticker` | Symbol | |
| `lastTrade.p` | `s.last_trade.price` | **Last trade price** | USD |
| `lastTrade.s` | `s.last_trade.size` | Trade size | shares |
| `lastTrade.t` | **`s.last_trade.sip_timestamp`** | Trade time | **nanoseconds** |
| `lastQuote.p` / `.P` | `s.last_quote.bid_price` / `.ask_price` | NBBO bid/ask | USD |
| `day.o/h/l/c/v/vw` | `s.day.open/high/low/close/volume/vwap` | Today's session bar so far | |
| `prevDay.c` | `s.prev_day.close` | **Previous close** | USD |
| `min.c`, `min.t` | `s.min.close`, `s.min.timestamp` | Latest minute bar | `t` in **milliseconds** |
| `todaysChange` | `s.todays_change` | Price − prev close | USD |
| `todaysChangePerc` | `s.todays_change_percent` | % change vs prev close | % |
| `updated` | `s.updated` | Last snapshot update | **nanoseconds** |
| `fmv` | `s.fair_market_value` | Fair market value (Business plan only) | USD |

> ⚠️ **Pitfalls**
> 1. **There is no `last_trade.timestamp` attribute.** `LastTrade` exposes `sip_timestamp`, `participant_timestamp` and `trf_timestamp`, all in **nanoseconds**. Convert with `/ 1e9`, not `/ 1000`. (The docs page doesn't state the unit for the snapshot `t`. The 19-digit sample values and the Last Trade page, which says "nanosecond accuracy", settle it.)
> 2. There is **no** `day.previous_close` or `day.change_percent` in stock snapshots. Use `prev_day.close` and the top-level `todays_change_percent`.
> 3. Every model field is `Optional`. `last_trade`, `last_quote` and `day` can be `None` or empty depending on the plan and time of day (§3).
> 4. Unknown tickers are silently left out of the v2 response.

### 4.2 Unified Snapshot (v3): explicit per-ticker errors, multi-asset

```
GET /v3/snapshot?ticker.any_of=AAPL,MSFT,SPY&limit=250
```

| Query param | Notes |
|---|---|
| `ticker.any_of` | Comma-separated, **max 250** (251 → HTTP 400). Batch larger lists. |
| `type` | `stocks`, `options`, `fx`, `crypto`, `indices` |
| `ticker`, `ticker.gt/gte/lt/lte` | Range filters |
| `limit` | Default **10**, max 250. Set it to `len(tickers)` or results get paginated. |
| `order`, `sort` | Ordering |

Each result has `ticker`, `type`, `name`, `market_status` (`open`, `closed`, `early_trading`, `late_trading`, `overnight_trading`), `session` (price, change, change_percent, open/high/low/close, previous_close, volume), `last_trade`, `last_quote`, and **for unknown symbols `"error": "NOT_FOUND"` plus `message`**. That makes v3 the better tool for **validating a ticker** a user wants to add to their watchlist.

```python
from itertools import batched   # Python 3.12+

def unified_snapshot(client, tickers: list[str]) -> dict[str, float | None]:
    out: dict[str, float | None] = {}
    for chunk in batched(tickers, 250):
        for s in client.list_universal_snapshots(ticker_any_of=list(chunk), limit=250):
            if s.error:                       # e.g. "NOT_FOUND"
                out[s.ticker] = None
                continue
            price = (s.last_trade.price if s.last_trade else None) or (s.session.price if s.session else None)
            out[s.ticker] = price
    return out
```

`list_universal_snapshots` returns an iterator that follows `next_url` on its own (pagination is on by default).

### 4.3 Single-ticker endpoints (detail views, not polling)

| Purpose | REST | Python | Plans |
|---|---|---|---|
| One ticker's snapshot | `GET /v2/snapshot/locale/us/markets/stocks/tickers/{T}` | `client.get_snapshot_ticker("stocks", "AAPL")` → `TickerSnapshot` | Starter+ |
| Last trade | `GET /v2/last/trade/{T}` | `client.get_last_trade("AAPL")` → `.price`, `.sip_timestamp` (ns) | Developer, Advanced |
| Last NBBO quote | `GET /v2/last/nbbo/{T}` | `client.get_last_quote("AAPL")` → `.bid_price`, `.ask_price` | Advanced only |
| Top gainers/losers | `GET /v2/snapshot/locale/us/markets/stocks/{gainers\|losers}` | `client.get_snapshot_direction("stocks", "gainers")` | Starter+ |

Polling these once per ticker uses N calls per cycle. Don't use them for the watchlist.

---

## 5. End-of-Day Prices for Multiple Tickers (works on the free plan)

### 5.1 Grouped Daily, "Daily Market Summary" (best EOD option: 1 call, all tickers)

```
GET /v2/aggs/grouped/locale/us/market/stocks/{YYYY-MM-DD}?adjusted=true
```

Returns the daily OHLCV bar for **every** US stock on that date. Filter it locally to the watchlist. **Available on all plans, including Basic (free).**

```python
from datetime import date, timedelta

def eod_closes(client, tickers: set[str], day: date) -> dict[str, float]:
    bars = client.get_grouped_daily_aggs(date=day.isoformat(), adjusted=True)  # -> list[GroupedDailyAgg]
    return {b.ticker: b.close for b in bars if b.ticker in tickers and b.close is not None}

def latest_eod_closes(client, tickers: set[str], max_lookback: int = 7) -> tuple[date, dict[str, float]]:
    """Walk back from yesterday until a trading day with data (handles weekends/holidays)."""
    d = date.today() - timedelta(days=1)
    for _ in range(max_lookback):
        closes = eod_closes(client, tickers, d)
        if closes:
            return d, closes
        d -= timedelta(days=1)
    return d, {}
```

Response fields per result: `T` (ticker) → `.ticker`, `o/h/l/c/v/vw/n` → `.open/.high/.low/.close/.volume/.vwap/.transactions`, `t` → `.timestamp` (**milliseconds**, end of the aggregate window). A non-trading day returns an empty `results`.

Each walk-back step costs one request. On the free plan's 5/min limit, keep `max_lookback` small and cache the result. It only changes once a day.

### 5.2 Previous Day Bar (per ticker)

```
GET /v2/aggs/ticker/{T}/prev
```

```python
prev = client.get_previous_close_agg("AAPL")   # -> list[PreviousCloseAgg] (usually 1 item)
close = prev[0].close if prev else None
```

All plans. This is one call per ticker, so 10 tickers on the free plan take about 2 minutes. Prefer Grouped Daily.

### 5.3 Daily Ticker Summary (open/close plus pre-market and after-hours)

```
GET /v1/open-close/{T}/{YYYY-MM-DD}
```

```python
oc = client.get_daily_open_close_agg("AAPL", "2026-12-15")
print(oc.open, oc.close, oc.pre_market, oc.after_hours, oc.volume)
```

### 5.4 Custom Bars: historical series (for seeding charts)

```
GET /v2/aggs/ticker/{T}/range/{multiplier}/{timespan}/{from}/{to}?adjusted=true&sort=asc&limit=5000
```

`timespan` is one of `minute`, `hour`, `day`, `week`, `month`, `quarter` or `year`. `from` and `to` take `YYYY-MM-DD` or a millisecond timestamp, and both are inclusive. `limit` defaults to 5000 with a maximum of 50000.

```python
# list_aggs paginates automatically via next_url
bars = list(client.list_aggs("AAPL", 1, "day", "2026-11-01", "2026-12-15", adjusted=True, sort="asc", limit=5000))
for b in bars:
    print(b.timestamp, b.open, b.high, b.low, b.close, b.volume)   # timestamp: ms, window start
```

---

## 6. Errors, Retries and Rate Limiting

| Situation | What the client does |
|---|---|
| Missing key | `massive.exceptions.AuthError` at construction |
| Any non-200 response | `massive.exceptions.BadResponse(<body text>)`. The body is JSON with `status` and `message`. |
| 401 | Invalid key → `BadResponse` |
| 403 `NOT_AUTHORIZED` | **Plan doesn't include the endpoint** (for example a snapshot on Basic) → `BadResponse` |
| 429, 413, 499, 500, 502, 503, 504 | Retried by urllib3 (`retries=3`, `backoff_factor=0.1` → 0.2 s, 0.4 s, 0.8 s), then `BadResponse` |
| Network failure | urllib3 exceptions after retries |

The built-in backoff is far too short to recover from a 5/min limit. **Pace the polling instead.** With one call per cycle, a 15 s interval is 4 req/min, which stays under the free limit.

Telling a 403 apart from other errors:

```python
import json
from massive.exceptions import BadResponse

try:
    snaps = client.get_snapshot_all("stocks", tickers=tickers)
except BadResponse as e:
    try:
        body = json.loads(str(e))
    except ValueError:
        body = {}
    if body.get("status") == "NOT_AUTHORIZED":
        ...  # plan lacks snapshots → switch to EOD mode (Grouped Daily)
    else:
        raise
```

---

## 7. Recommended Price-Extraction Logic

A ticker's snapshot may lack some sections depending on plan and session. Resolve the best available price in this order:

```python
def snapshot_price(s) -> tuple[float, float] | None:
    """Return (price, unix_seconds) from a TickerSnapshot, or None."""
    lt = s.last_trade
    if lt and lt.price:
        ts = (lt.sip_timestamp or s.updated or 0) / 1e9            # nanoseconds → seconds
        return lt.price, ts
    if s.min and s.min.close:
        return s.min.close, (s.min.timestamp or 0) / 1e3           # milliseconds → seconds
    if s.day and s.day.close:
        return s.day.close, (s.updated or 0) / 1e9
    if s.prev_day and s.prev_day.close:                            # just after the 9 PM ET clear
        return s.prev_day.close, (s.updated or 0) / 1e9
    return None
```

If the timestamp resolves to `0`, use `time.time()` instead.

---

## 8. End-to-End Example: Poll the Watchlist

```python
"""Poll Massive for a watchlist; works on any plan (snapshot if allowed, else EOD)."""
import asyncio, json, time
from datetime import date, timedelta
from massive import RESTClient
from massive.exceptions import BadResponse

WATCHLIST = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "NFLX"]

def fetch_realtime(client) -> dict[str, tuple[float, float]]:
    out = {}
    for s in client.get_snapshot_all("stocks", tickers=WATCHLIST):
        r = snapshot_price(s)              # from §7
        if r:
            out[s.ticker] = r
    return out

def fetch_eod(client) -> dict[str, tuple[float, float]]:
    d, closes = latest_eod_closes(client, set(WATCHLIST))   # from §5.1
    return {t: (p, time.time()) for t, p in closes.items()}

async def main(interval: float = 15.0):
    client = RESTClient()
    mode = "snapshot"
    while True:
        try:
            fetch = fetch_realtime if mode == "snapshot" else fetch_eod
            prices = await asyncio.to_thread(fetch, client)
            print(mode, {t: p for t, (p, _) in prices.items()})
        except BadResponse as e:
            if '"NOT_AUTHORIZED"' in str(e) and mode == "snapshot":
                mode = "eod"               # free plan → fall back
                continue
            print("poll failed:", e)
        await asyncio.sleep(interval if mode == "snapshot" else 300)

asyncio.run(main())
```

---

## 9. Quick Reference

| Need | Endpoint | Python | Calls for N tickers | Min plan |
|---|---|---|---|---|
| Live/delayed prices, many tickers | `/v2/snapshot/locale/us/markets/stocks/tickers` | `get_snapshot_all` | 1 | Starter |
| Same, with per-ticker errors | `/v3/snapshot` | `list_universal_snapshots` | ⌈N/250⌉ | Starter |
| EOD, many tickers | `/v2/aggs/grouped/locale/us/market/stocks/{date}` | `get_grouped_daily_aggs` | 1 | Basic (free) |
| Previous close, one ticker | `/v2/aggs/ticker/{T}/prev` | `get_previous_close_agg` | N | Basic |
| Historical bars | `/v2/aggs/ticker/{T}/range/...` | `list_aggs` | N | Basic |
| Last trade | `/v2/last/trade/{T}` | `get_last_trade` | N | Developer |
| Last quote | `/v2/last/nbbo/{T}` | `get_last_quote` | N | Advanced |

**Timestamp units:** snapshot `lastTrade.t`, `lastQuote.t` and `updated` are **nanoseconds**, as are Last Trade/Quote `t`, `f` and `y`. Aggregate `t` and snapshot `min.t` are **milliseconds**.

---

## Sources

- Full Market Snapshot: https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot
- Single Ticker Snapshot: https://massive.com/docs/rest/stocks/snapshots/single-ticker-snapshot
- Unified Snapshot: https://massive.com/docs/rest/stocks/snapshots/unified-snapshot
- Stocks overview (sessions, endpoint list): https://massive.com/docs/rest/stocks/overview
- Previous Day Bar, Daily Market Summary, Daily Ticker Summary, Custom Bars: https://massive.com/docs/rest/stocks/aggregates/
- Last Trade / Last Quote: https://massive.com/docs/rest/stocks/trades-quotes/
- KB, snapshot ticker limit: https://massive.com/knowledge-base/article/what-is-the-max-number-of-tickers-i-can-pass-through-polygons-snapshot
- Pricing: https://massive.com/pricing
- Docs index: https://massive.com/docs/llms.txt
- Python client source: `massive` 2.2.0 (`massive/rest/snapshot.py`, `aggs.py`, `trades.py`, `models/*.py`, `base.py`)
