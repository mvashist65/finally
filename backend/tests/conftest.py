"""Pytest configuration and fixtures."""

import pytest

from app.market import MarketDataSource, PriceCache


@pytest.fixture
def event_loop_policy():
    """Use the default event loop policy for all async tests."""
    import asyncio

    return asyncio.DefaultEventLoopPolicy()


@pytest.fixture(autouse=True)
def isolated_env(tmp_path, monkeypatch):
    """No test may touch the real database, the real .env or a real LLM / market API."""
    monkeypatch.setenv("FINALLY_DB_PATH", str(tmp_path / "db" / "finally.db"))
    monkeypatch.setenv("LLM_MOCK", "true")
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)

    from app.services.common import reset_open_prices

    reset_open_prices()


class FakeMarketSource(MarketDataSource):
    """In-memory market source: adding a ticker gives it a price of 100.0."""

    def __init__(self, price_cache: PriceCache, seed_price: float | None = 100.0) -> None:
        self.cache = price_cache
        self.seed_price = seed_price
        self.tickers: list[str] = []

    async def start(self, tickers: list[str]) -> None:
        for ticker in tickers:
            await self.add_ticker(ticker)

    async def stop(self) -> None:
        pass

    async def add_ticker(self, ticker: str) -> None:
        if ticker not in self.tickers:
            self.tickers.append(ticker)
            if self.seed_price is not None:
                self.cache.update(ticker, self.seed_price)

    async def remove_ticker(self, ticker: str) -> None:
        if ticker in self.tickers:
            self.tickers.remove(ticker)
        self.cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return list(self.tickers)


@pytest.fixture
def price_cache() -> PriceCache:
    """A cache with fixed prices for the tickers the service tests trade."""
    cache = PriceCache()
    cache.update("AAPL", 100.0)
    cache.update("MSFT", 200.0)
    return cache


@pytest.fixture
def market_source(price_cache) -> FakeMarketSource:
    source = FakeMarketSource(price_cache)
    source.tickers = ["AAPL", "MSFT"]
    return source
