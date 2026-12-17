"""Tests for the SSE streaming endpoint."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

from app.market.cache import PriceCache
from app.market.stream import _generate_events, create_stream_router


def make_request(disconnects: list[bool], host: str | None = "127.0.0.1") -> SimpleNamespace:
    """A stand-in for a Starlette Request: client address + disconnect sequence."""
    client = SimpleNamespace(host=host) if host is not None else None
    return SimpleNamespace(client=client, is_disconnected=AsyncMock(side_effect=disconnects))


async def collect(cache: PriceCache, request: SimpleNamespace) -> list[str]:
    """Drain the generator until the fake client disconnects."""
    return [event async for event in _generate_events(cache, request, interval=0.001)]


def parse(event: str) -> dict:
    assert event.startswith("data: ")
    assert event.endswith("\n\n")
    return json.loads(event[len("data: ") :])


class TestGenerateEvents:
    """Unit tests for the SSE event generator."""

    async def test_first_event_is_retry_directive(self):
        events = await collect(PriceCache(), make_request([True]))
        assert events == ["retry: 1000\n\n"]

    async def test_emits_price_payload(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00, timestamp=1000.0)
        cache.update("AAPL", 191.50, timestamp=1001.0)
        cache.update("GOOGL", 175.25, timestamp=1001.0)

        events = await collect(cache, make_request([False, True]))

        assert len(events) == 2
        data = parse(events[1])
        assert set(data) == {"AAPL", "GOOGL"}
        assert data["AAPL"] == {
            "ticker": "AAPL",
            "price": 191.5,
            "previous_price": 190.0,
            "timestamp": 1001.0,
            "change": 1.5,
            "change_percent": cache.get("AAPL").change_percent,
            "direction": "up",
        }
        assert data["GOOGL"]["direction"] == "flat"

    async def test_no_event_when_cache_is_empty(self):
        events = await collect(PriceCache(), make_request([False, False, True]))
        assert events == ["retry: 1000\n\n"]

    async def test_no_duplicate_event_when_version_unchanged(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)

        events = await collect(cache, make_request([False, False, False, True]))

        # retry directive + exactly one data event despite three polls
        assert len(events) == 2

    async def test_new_event_after_cache_update(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        gen = _generate_events(cache, make_request([False, False, True]), interval=0.001)

        assert await anext(gen) == "retry: 1000\n\n"
        assert parse(await anext(gen))["AAPL"]["price"] == 190.0

        cache.update("AAPL", 192.00)
        second = parse(await anext(gen))
        assert second["AAPL"]["price"] == 192.0
        assert second["AAPL"]["direction"] == "up"

        remaining = [event async for event in gen]
        assert remaining == []

    async def test_removed_ticker_drops_out_of_payload(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        cache.update("GOOGL", 175.00)
        gen = _generate_events(cache, make_request([False, False, True]), interval=0.001)

        await anext(gen)
        assert set(parse(await anext(gen))) == {"AAPL", "GOOGL"}

        cache.remove("GOOGL")
        cache.update("AAPL", 190.50)
        assert set(parse(await anext(gen))) == {"AAPL"}
        await gen.aclose()

    async def test_stops_on_disconnect(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        request = make_request([False, True])

        await asyncio.wait_for(collect(cache, request), timeout=2)

        assert request.is_disconnected.await_count == 2

    async def test_handles_missing_client_address(self):
        events = await collect(PriceCache(), make_request([True], host=None))
        assert events == ["retry: 1000\n\n"]

    async def test_cancellation_ends_stream_cleanly(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        request = SimpleNamespace(
            client=SimpleNamespace(host="127.0.0.1"),
            is_disconnected=AsyncMock(return_value=False),
        )
        received: list[str] = []

        async def consume() -> None:
            async for event in _generate_events(cache, request, interval=10):
                received.append(event)

        task = asyncio.create_task(consume())
        while len(received) < 2:
            await asyncio.sleep(0.001)
        task.cancel()
        # The generator swallows the cancellation and finishes normally
        await asyncio.wait_for(task, timeout=2)
        assert len(received) == 2


class TestCreateStreamRouter:
    """Tests for the router factory."""

    def test_registers_prices_route(self):
        router = create_stream_router(PriceCache())
        assert [r.path for r in router.routes] == ["/api/stream/prices"]
        assert router.routes[0].methods == {"GET"}

    def test_each_call_returns_independent_router(self):
        first = create_stream_router(PriceCache())
        second = create_stream_router(PriceCache())

        assert first is not second
        assert len(first.routes) == 1
        assert len(second.routes) == 1

    def test_router_mounts_on_app(self):
        app = FastAPI()
        app.include_router(create_stream_router(PriceCache()))
        assert "/api/stream/prices" in [r.path for r in app.routes]

    async def test_endpoint_returns_sse_response(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        router = create_stream_router(cache)

        response = await router.routes[0].endpoint(make_request([False, True]))

        assert isinstance(response, StreamingResponse)
        assert response.media_type == "text/event-stream"
        assert response.headers["cache-control"] == "no-cache"
        assert response.headers["x-accel-buffering"] == "no"
        chunks = [chunk async for chunk in response.body_iterator]
        assert chunks[0] == "retry: 1000\n\n"
        assert parse(chunks[1])["AAPL"]["price"] == 190.0
