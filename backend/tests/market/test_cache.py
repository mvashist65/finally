"""Tests for PriceCache."""

import threading

from app.market.cache import PriceCache


class TestPriceCache:
    """Unit tests for the PriceCache."""

    def test_update_and_get(self):
        """Test updating and getting a price."""
        cache = PriceCache()
        update = cache.update("AAPL", 190.50)
        assert update.ticker == "AAPL"
        assert update.price == 190.50
        assert cache.get("AAPL") == update

    def test_first_update_is_flat(self):
        """Test that the first update has flat direction."""
        cache = PriceCache()
        update = cache.update("AAPL", 190.50)
        assert update.direction == "flat"
        assert update.previous_price == 190.50

    def test_direction_up(self):
        """Test price update with upward direction."""
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        update = cache.update("AAPL", 191.00)
        assert update.direction == "up"
        assert update.change == 1.00

    def test_direction_down(self):
        """Test price update with downward direction."""
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        update = cache.update("AAPL", 189.00)
        assert update.direction == "down"
        assert update.change == -1.00

    def test_remove(self):
        """Test removing a ticker from cache."""
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        cache.remove("AAPL")
        assert cache.get("AAPL") is None

    def test_remove_nonexistent(self):
        """Test removing a ticker that doesn't exist."""
        cache = PriceCache()
        cache.remove("AAPL")  # Should not raise

    def test_get_all(self):
        """Test getting all prices."""
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        cache.update("GOOGL", 175.00)
        all_prices = cache.get_all()
        assert set(all_prices.keys()) == {"AAPL", "GOOGL"}

    def test_version_increments(self):
        """Test that version counter increments."""
        cache = PriceCache()
        v0 = cache.version
        cache.update("AAPL", 190.00)
        assert cache.version == v0 + 1
        cache.update("AAPL", 191.00)
        assert cache.version == v0 + 2

    def test_get_price_convenience(self):
        """Test the convenience get_price method."""
        cache = PriceCache()
        cache.update("AAPL", 190.50)
        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("NOPE") is None

    def test_len(self):
        """Test __len__ method."""
        cache = PriceCache()
        assert len(cache) == 0
        cache.update("AAPL", 190.00)
        assert len(cache) == 1
        cache.update("GOOGL", 175.00)
        assert len(cache) == 2

    def test_contains(self):
        """Test __contains__ method."""
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        assert "AAPL" in cache
        assert "GOOGL" not in cache

    def test_custom_timestamp(self):
        """Test updating with a custom timestamp."""
        cache = PriceCache()
        custom_ts = 1234567890.0
        update = cache.update("AAPL", 190.50, timestamp=custom_ts)
        assert update.timestamp == custom_ts

    def test_price_rounding(self):
        """Test that prices are rounded to 2 decimal places."""
        cache = PriceCache()
        update = cache.update("AAPL", 190.12345)
        assert update.price == 190.12

    def test_concurrent_writes_are_not_lost(self):
        """Many threads writing at once: every update is counted, none corrupted."""
        cache = PriceCache()
        n_threads, n_updates = 8, 500
        tickers = [f"T{i}" for i in range(n_threads)]
        start = threading.Barrier(n_threads)

        def writer(ticker: str) -> None:
            start.wait()
            for i in range(1, n_updates + 1):
                cache.update(ticker, float(i))

        threads = [threading.Thread(target=writer, args=(t,)) for t in tickers]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert cache.version == n_threads * n_updates
        assert len(cache) == n_threads
        for ticker in tickers:
            update = cache.get(ticker)
            assert update.price == float(n_updates)
            assert update.previous_price == float(n_updates - 1)

    def test_concurrent_writes_to_same_ticker(self):
        """Threads contending on one ticker never lose a version bump."""
        cache = PriceCache()
        n_threads, n_updates = 8, 500
        start = threading.Barrier(n_threads)

        def writer() -> None:
            start.wait()
            for i in range(1, n_updates + 1):
                cache.update("AAPL", float(i))

        threads = [threading.Thread(target=writer) for _ in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert cache.version == n_threads * n_updates
        assert len(cache) == 1

    def test_concurrent_readers_and_writers(self):
        """Readers taking snapshots while writers update and remove never raise."""
        cache = PriceCache()
        errors: list[Exception] = []
        stop = threading.Event()

        def writer() -> None:
            for i in range(1, 2001):
                cache.update(f"T{i % 20}", float(i))
                if i % 7 == 0:
                    cache.remove(f"T{(i + 3) % 20}")
            stop.set()

        def reader() -> None:
            try:
                last = 0
                while not stop.is_set():
                    for update in cache.get_all().values():
                        assert update.price > 0
                    version = cache.version
                    assert version >= last
                    last = version
            except Exception as exc:  # noqa: BLE001 - surfaced via the errors list
                errors.append(exc)

        readers = [threading.Thread(target=reader) for _ in range(4)]
        for t in readers:
            t.start()
        w = threading.Thread(target=writer)
        w.start()
        w.join()
        for t in readers:
            t.join()

        assert errors == []
