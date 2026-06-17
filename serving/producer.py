"""Feed producers for the Fluss serving layer.

This module owns the two ways the serving app gets live trade data into Fluss:

* :func:`run_synthetic_feed` -- a self-contained random-walk price simulator.
  It needs no network access and is the default feed. Each product starts at a
  different base price and random-walks every tick, emitting a trade to the
  ``serving_trades`` log table and upserting the rolling state into the
  ``serving_ticker`` primary-key table.

* :func:`run_coinbase_feed` -- a best-effort bridge from Coinbase's public
  ``matches`` WebSocket channel into the same two tables. It requires internet
  access. Any transport hiccup is swallowed and retried so the app never dies.

Both feeds share :func:`make_feed_task`, which the FastAPI app launches as an
``asyncio`` background task. The module is also runnable standalone::

    python -m serving.producer --feed synthetic --duration 30
    python serving/producer.py --feed coinbase --duration 60

The standalone entrypoint connects to Fluss itself, creates the contract tables
and runs the chosen feed for ``--duration`` seconds.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Iterable

import pyarrow as pa

import fluss

# --------------------------------------------------------------------------- #
# Serving contract: database, table paths and Arrow schemas. The FastAPI app
# and the tutorial notebooks both import these so everyone agrees on the shape.
# --------------------------------------------------------------------------- #

DATABASE = "fluss"
TRADES_TABLE = "serving_trades"
TICKER_TABLE = "serving_ticker"

TRADES_PATH = fluss.TablePath(DATABASE, TRADES_TABLE)
TICKER_PATH = fluss.TablePath(DATABASE, TICKER_TABLE)

TRADES_SCHEMA = pa.schema(
    [
        pa.field("trade_id", pa.int64()),
        pa.field("product_id", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("size", pa.float64()),
        pa.field("side", pa.string()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
    ]
)

TICKER_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.string()),
        pa.field("last_price", pa.float64()),
        pa.field("best_bid", pa.float64()),
        pa.field("best_ask", pa.float64()),
        pa.field("volume", pa.float64()),
        pa.field("last_ts", pa.timestamp("us", tz="UTC")),
    ]
)

# Order book: a fixed ladder of price levels per product, modelled as a PK table
# keyed by (product_id, side, level). Each tick overwrites the same 2*N keys, so
# the book is a continuously-updating materialized view rather than an
# ever-growing log -- a clean demonstration of "a live order book living in a
# primary-key table". `level` 0 is the top of book (best bid / best ask).
ORDERBOOK_TABLE = "serving_orderbook"
ORDERBOOK_PATH = fluss.TablePath(DATABASE, ORDERBOOK_TABLE)
ORDERBOOK_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.string()),
        pa.field("side", pa.string()),          # "bid" or "ask"
        pa.field("level", pa.int32()),          # 0 = best, increasing into the book
        pa.field("price", pa.float64()),
        pa.field("size", pa.float64()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
    ]
)
ORDERBOOK_LEVELS = 10

# Historical OHLCV candles for the charting page. An append-only LOG table seeded
# once at startup: REAL hourly candles pulled from Coinbase for the real product
# universe, plus simulated history for the synthetic products. This is the
# "scroll/zoom over the past + technical indicators" data source.
CANDLES_TABLE = "serving_candles"
CANDLES_PATH = fluss.TablePath(DATABASE, CANDLES_TABLE)
CANDLES_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.string()),
        pa.field("source", pa.string()),       # "real" or "synthetic"
        pa.field("bucket_start", pa.int64()),  # epoch seconds (candle open time)
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.float64()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
    ]
)
CANDLE_GRANULARITY = 3600   # 1-hour candles
HISTORY_CANDLES = 600       # how many synthetic candles to simulate per product

BUCKET_COUNT = 3

COINBASE_REST_URL = "https://api.exchange.coinbase.com"

# Synthetic starting prices. Products not listed here fall back to a default.
DEFAULT_BASE_PRICES = {
    "ACME": 100.0,
    "GLOBEX": 250.0,
    "INITECH": 40.0,
}

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"


# --------------------------------------------------------------------------- #
# Cluster bootstrap helpers (also used by app.py).
# --------------------------------------------------------------------------- #


def get_bootstrap() -> str:
    """Return the Fluss bootstrap address from the environment."""
    return os.environ.get("FLUSS_BOOTSTRAP_SERVERS", "coordinator-server:9123")


def get_products() -> list[str]:
    """Return the configured product universe for the synthetic feed."""
    raw = os.environ.get("SERVING_PRODUCTS", "ACME,GLOBEX,INITECH")
    return [p.strip() for p in raw.split(",") if p.strip()]


def get_real_products() -> list[str]:
    """Return the real (Coinbase) product universe used for candle backfill."""
    raw = os.environ.get("SERVING_REAL_PRODUCTS", "BTC-USD,ETH-USD")
    return [p.strip() for p in raw.split(",") if p.strip()]


def get_feed() -> str:
    """Return the configured feed name (``synthetic`` default, or ``coinbase``)."""
    return os.environ.get("SERVING_FEED", "synthetic").strip().lower()


async def connect_with_retry(
    bootstrap: str | None = None,
    *,
    attempts: int = 60,
    delay_s: float = 1.0,
) -> "fluss.FlussConnection":
    """Connect to Fluss, retrying with a gentle backoff.

    The cluster is frequently still starting when the serving container boots,
    so :meth:`fluss.FlussConnection.create` is retried up to ``attempts`` times.
    """
    bootstrap = bootstrap or get_bootstrap()
    config = fluss.Config({"bootstrap.servers": bootstrap})
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            conn = await fluss.FlussConnection.create(config)
            return conn
        except Exception as exc:  # noqa: BLE001 -- transport/startup races
            last_exc = exc
            await asyncio.sleep(delay_s)
    raise RuntimeError(
        f"could not connect to Fluss at {bootstrap} after {attempts} attempts"
    ) from last_exc


async def await_bucket_leader(
    admin,
    table_path: "fluss.TablePath",
    *,
    attempts: int = 60,
    delay_s: float = 0.5,
) -> None:
    """Block until bucket 0 of ``table_path`` has an elected leader.

    Newly created tables are not immediately writable; ``list_offsets`` raises a
    :class:`fluss.FlussError` until a bucket leader exists. The final attempt is
    left un-guarded so a genuine misconfiguration surfaces as an exception.
    """
    for _ in range(attempts):
        try:
            await admin.list_offsets(
                table_path, bucket_ids=[0], offset_spec=fluss.OffsetSpec.earliest()
            )
            return
        except fluss.FlussError:
            await asyncio.sleep(delay_s)
    await admin.list_offsets(
        table_path, bucket_ids=[0], offset_spec=fluss.OffsetSpec.earliest()
    )


async def ensure_tables(admin, *, recreate: bool = False) -> None:
    """Create the two serving-contract tables, idempotently.

    With ``recreate=True`` the tables are dropped first (used by the standalone
    runner so each run starts clean). The serving app uses ``recreate=False`` so
    it can attach to an already-running cluster without losing data.
    """
    trades_desc = fluss.TableDescriptor(
        fluss.Schema(TRADES_SCHEMA), bucket_count=BUCKET_COUNT
    )
    ticker_desc = fluss.TableDescriptor(
        fluss.Schema(TICKER_SCHEMA, primary_keys=["product_id"]),
        bucket_count=BUCKET_COUNT,
    )
    orderbook_desc = fluss.TableDescriptor(
        fluss.Schema(ORDERBOOK_SCHEMA, primary_keys=["product_id", "side", "level"]),
        bucket_count=BUCKET_COUNT,
    )
    candles_desc = fluss.TableDescriptor(
        fluss.Schema(CANDLES_SCHEMA), bucket_count=BUCKET_COUNT
    )

    if recreate:
        await admin.drop_table(TRADES_PATH, ignore_if_not_exists=True)
        await admin.drop_table(TICKER_PATH, ignore_if_not_exists=True)
        await admin.drop_table(ORDERBOOK_PATH, ignore_if_not_exists=True)
        await admin.drop_table(CANDLES_PATH, ignore_if_not_exists=True)

    await admin.create_table(TRADES_PATH, trades_desc, ignore_if_exists=True)
    await admin.create_table(TICKER_PATH, ticker_desc, ignore_if_exists=True)
    await admin.create_table(ORDERBOOK_PATH, orderbook_desc, ignore_if_exists=True)
    await admin.create_table(CANDLES_PATH, candles_desc, ignore_if_exists=True)

    await await_bucket_leader(admin, TRADES_PATH)
    await await_bucket_leader(admin, TICKER_PATH)
    await await_bucket_leader(admin, ORDERBOOK_PATH)
    await await_bucket_leader(admin, CANDLES_PATH)


# --------------------------------------------------------------------------- #
# Historical candle backfill (real Coinbase) + synthetic candle seeding.
# --------------------------------------------------------------------------- #


def _fetch_coinbase_candles(
    product_id: str,
    granularity: int = CANDLE_GRANULARITY,
    pages: int = 3,
) -> list[list[float]]:
    """Fetch historical candles from Coinbase's public REST API (synchronous).

    Each request returns up to 300 candles ``[time, low, high, open, close,
    volume]`` newest-first; we page backwards ``pages`` times for more history.
    Raises on transport/HTTP errors so the caller can skip the product.
    """
    import requests  # local import keeps offline/synthetic deployments light

    session = requests.Session()
    rows: list[list[float]] = []
    end_dt = datetime.now(timezone.utc)
    for _ in range(pages):
        start_dt = end_dt - timedelta(seconds=granularity * 300)
        resp = session.get(
            f"{COINBASE_REST_URL}/products/{product_id}/candles",
            params={
                "granularity": granularity,
                "start": start_dt.isoformat(),
                "end": end_dt.isoformat(),
            },
            timeout=10,
        )
        resp.raise_for_status()
        data = resp.json()
        if not data:
            break
        rows.extend(data)
        oldest = min(int(c[0]) for c in data)
        end_dt = datetime.fromtimestamp(oldest, tz=timezone.utc)
        time.sleep(0.34)  # stay under the ~10 req/s public rate limit
    return rows


async def backfill_real_candles(
    conn: "fluss.FlussConnection",
    products: Iterable[str] | None = None,
    *,
    granularity: int = CANDLE_GRANULARITY,
    pages: int = 3,
) -> int:
    """Append real Coinbase historical candles into ``serving_candles``.

    Best-effort: a product that fails (e.g. no internet) is skipped with a log
    line so the synthetic side still works. Returns the number of candles
    written.
    """
    products = list(products) if products is not None else get_real_products()
    table = await conn.get_table(CANDLES_PATH)
    writer = table.new_append().create_writer()

    total = 0
    for product in products:
        try:
            raw = await asyncio.to_thread(
                _fetch_coinbase_candles, product, granularity, pages
            )
        except Exception as exc:  # noqa: BLE001 -- network optional
            print(f"[candles] real backfill for {product} skipped: {exc}")
            continue

        seen: set[int] = set()
        rows: list[dict] = []
        for candle in raw:
            t = int(candle[0])
            if t in seen:
                continue
            seen.add(t)
            low, high, open_, close, volume = (float(candle[i]) for i in range(1, 6))
            rows.append(
                {
                    "product_id": product,
                    "source": "real",
                    "bucket_start": t,
                    "open": open_,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                    "ts": datetime.fromtimestamp(t, tz=timezone.utc),
                }
            )
        if rows:
            writer.write_arrow(pa.Table.from_pylist(rows, schema=CANDLES_SCHEMA))
            total += len(rows)
            print(f"[candles] real {product}: {len(rows)} candles")

    await writer.flush()
    return total


async def seed_synthetic_candles(
    conn: "fluss.FlussConnection",
    products: Iterable[str] | None = None,
    *,
    granularity: int = CANDLE_GRANULARITY,
    count: int = HISTORY_CANDLES,
) -> int:
    """Simulate and append ``count`` historical candles per synthetic product.

    A coherent random walk runs forward from ``count`` buckets ago to now, with a
    few intrabar steps per candle so the OHLC relationships are realistic. Gives
    the charting page immediate scroll/zoom history for the non-real side.
    """
    products = list(products) if products is not None else get_products()
    table = await conn.get_table(CANDLES_PATH)
    writer = table.new_append().create_writer()

    now = int(time.time())
    now -= now % granularity
    start_t = now - granularity * count

    total = 0
    for product in products:
        price = DEFAULT_BASE_PRICES.get(product, 100.0)
        rows: list[dict] = []
        for i in range(count):
            t = start_t + i * granularity
            open_ = price
            high = low = close = open_
            for _ in range(6):  # intrabar walk
                price = max(0.01, price * (1.0 + random.uniform(-0.012, 0.012)))
                high = max(high, price)
                low = min(low, price)
                close = price
            rows.append(
                {
                    "product_id": product,
                    "source": "synthetic",
                    "bucket_start": t,
                    "open": round(open_, 4),
                    "high": round(high, 4),
                    "low": round(low, 4),
                    "close": round(close, 4),
                    "volume": round(random.uniform(50.0, 500.0), 4),
                    "ts": datetime.fromtimestamp(t, tz=timezone.utc),
                }
            )
        writer.write_arrow(pa.Table.from_pylist(rows, schema=CANDLES_SCHEMA))
        total += len(rows)
        print(f"[candles] synthetic {product}: {len(rows)} candles")

    await writer.flush()
    return total


# --------------------------------------------------------------------------- #
# Per-product rolling state.
# --------------------------------------------------------------------------- #


class ProductState:
    """Mutable rolling state for one product, shared across feed ticks."""

    __slots__ = ("product_id", "price", "volume")

    def __init__(self, product_id: str, price: float) -> None:
        self.product_id = product_id
        self.price = price
        self.volume = 0.0


def _now() -> datetime:
    """Current UTC time with microsecond precision for ``timestamp(us, UTC)``."""
    return datetime.now(timezone.utc)


def _ticker_row(state: ProductState, ts: datetime) -> dict:
    """Build a ``serving_ticker`` upsert row from rolling product state."""
    price = state.price
    return {
        "product_id": state.product_id,
        "last_price": price,
        "best_bid": price * 0.999,
        "best_ask": price * 1.001,
        "volume": state.volume,
        "last_ts": ts,
    }


def orderbook_rows(
    product_id: str,
    mid: float,
    ts: datetime,
    *,
    levels: int = ORDERBOOK_LEVELS,
) -> list[dict]:
    """Synthesize a plausible ``levels``-deep order book around ``mid``.

    Real exchange L2 feeds (e.g. Coinbase ``level2``) require authentication, so
    we generate a realistic-looking ladder instead: a tight top-of-book spread
    that widens slightly per level, with random sizes that tend to grow deeper
    into the book. Returns ``2 * levels`` upsert rows (a bid and an ask per
    level), all sharing the snapshot timestamp ``ts``.
    """
    half_spread = mid * 0.0005          # ~5 bps half-spread at the top of book
    step = mid * 0.0008                 # ~8 bps between successive levels
    rows: list[dict] = []
    for level in range(levels):
        ask_price = round(mid + half_spread + step * level, 4)
        bid_price = round(max(0.01, mid - half_spread - step * level), 4)
        depth_factor = 1.0 + 0.18 * level
        rows.append(
            {
                "product_id": product_id,
                "side": "ask",
                "level": level,
                "price": ask_price,
                "size": round(random.uniform(0.2, 3.0) * depth_factor, 4),
                "ts": ts,
            }
        )
        rows.append(
            {
                "product_id": product_id,
                "side": "bid",
                "level": level,
                "price": bid_price,
                "size": round(random.uniform(0.2, 3.0) * depth_factor, 4),
                "ts": ts,
            }
        )
    return rows


# --------------------------------------------------------------------------- #
# Synthetic feed.
# --------------------------------------------------------------------------- #


async def run_synthetic_feed(
    conn: "fluss.FlussConnection",
    products: Iterable[str],
    *,
    interval_s: float = 0.25,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Random-walk price simulator writing trades + ticker into Fluss.

    Every ``interval_s`` seconds and for every product, the price takes a small
    multiplicative random step, a trade row is appended to ``serving_trades``,
    and the rolling state is upserted into ``serving_ticker``. Writers are
    flushed each tick so readers and the dashboard see fresh data promptly.
    """
    products = list(products)
    states = {
        p: ProductState(p, DEFAULT_BASE_PRICES.get(p, 100.0)) for p in products
    }

    trades_table = await conn.get_table(TRADES_PATH)
    ticker_table = await conn.get_table(TICKER_PATH)
    orderbook_table = await conn.get_table(ORDERBOOK_PATH)
    trade_writer = trades_table.new_append().create_writer()
    ticker_writer = ticker_table.new_upsert().create_writer()
    book_writer = orderbook_table.new_upsert().create_writer()

    trade_id = 0
    try:
        while stop_event is None or not stop_event.is_set():
            ts = _now()
            batch_rows: list[dict] = []
            for product in products:
                state = states[product]
                # Multiplicative random walk keeps prices positive and gentle.
                drift = random.uniform(-0.004, 0.004)
                state.price = max(0.01, state.price * (1.0 + drift))
                size = round(random.uniform(0.1, 5.0), 4)
                side = random.choice(("buy", "sell"))
                state.volume += size

                trade_id += 1
                batch_rows.append(
                    {
                        "trade_id": trade_id,
                        "product_id": product,
                        "price": round(state.price, 4),
                        "size": size,
                        "side": side,
                        "ts": ts,
                    }
                )
                ticker_writer.upsert(_ticker_row(state, ts))
                # Refresh the order book ladder around the new mid price.
                for row in orderbook_rows(product, state.price, ts):
                    book_writer.upsert(row)

            trade_writer.write_arrow(
                pa.Table.from_pylist(batch_rows, schema=TRADES_SCHEMA)
            )
            await trade_writer.flush()
            await ticker_writer.flush()
            await book_writer.flush()

            await asyncio.sleep(interval_s)
    except asyncio.CancelledError:
        # Graceful shutdown: drain whatever is buffered, then re-raise.
        try:
            await trade_writer.flush()
            await ticker_writer.flush()
            await book_writer.flush()
        except Exception:  # noqa: BLE001
            pass
        raise


# --------------------------------------------------------------------------- #
# Coinbase feed (best-effort, requires internet).
# --------------------------------------------------------------------------- #


def _coinbase_subscribe(ws, products: list[str]) -> None:
    """Send the ``matches`` subscription frame to a Coinbase WS connection."""
    ws.send(
        json.dumps(
            {
                "type": "subscribe",
                "product_ids": products,
                "channels": ["matches"],
            }
        )
    )


def _parse_coinbase_ts(raw: str | None) -> datetime:
    """Parse a Coinbase ISO timestamp, falling back to now() on any problem."""
    if not raw:
        return _now()
    try:
        # Coinbase emits e.g. "2024-01-01T00:00:00.000000Z".
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(
            timezone.utc
        )
    except ValueError:
        return _now()


async def run_coinbase_feed(
    conn: "fluss.FlussConnection",
    products: Iterable[str],
    *,
    stop_event: asyncio.Event | None = None,
    recv_timeout_s: float = 10.0,
) -> None:
    """Bridge Coinbase public ``matches`` into the serving tables (best effort).

    The synchronous ``websocket-client`` socket is driven inside
    :func:`asyncio.to_thread` so it never blocks the event loop. Connection or
    parse failures are swallowed and the socket is reconnected after a short
    pause, so the feed survives transient network problems.
    """
    import websocket  # imported lazily so synthetic-only deployments stay light

    products = list(products)
    states: dict[str, ProductState] = {}

    trades_table = await conn.get_table(TRADES_PATH)
    ticker_table = await conn.get_table(TICKER_PATH)
    orderbook_table = await conn.get_table(ORDERBOOK_PATH)
    trade_writer = trades_table.new_append().create_writer()
    ticker_writer = ticker_table.new_upsert().create_writer()
    book_writer = orderbook_table.new_upsert().create_writer()

    try:
        while stop_event is None or not stop_event.is_set():
            ws = None
            try:
                ws = await asyncio.to_thread(
                    websocket.create_connection, COINBASE_WS_URL, timeout=recv_timeout_s
                )
                ws.settimeout(recv_timeout_s)
                _coinbase_subscribe(ws, products)

                while stop_event is None or not stop_event.is_set():
                    try:
                        raw = await asyncio.to_thread(ws.recv)
                    except Exception:  # noqa: BLE001 -- recv timeout / drop
                        break
                    if not raw:
                        continue
                    try:
                        msg = json.loads(raw)
                    except (ValueError, TypeError):
                        continue

                    mtype = msg.get("type")
                    if mtype not in ("match", "last_match"):
                        continue  # skip "subscriptions" and heartbeats

                    product = msg.get("product_id")
                    if product is None:
                        continue
                    try:
                        price = float(msg.get("price"))
                        size = float(msg.get("size"))
                    except (TypeError, ValueError):
                        continue
                    side = str(msg.get("side", "")).lower() or "buy"
                    trade_id = int(msg.get("trade_id") or 0)
                    ts = _parse_coinbase_ts(msg.get("time"))

                    state = states.get(product)
                    if state is None:
                        state = ProductState(product, price)
                        states[product] = state
                    state.price = price
                    state.volume += size

                    trade_writer.write_arrow(
                        pa.Table.from_pylist(
                            [
                                {
                                    "trade_id": trade_id,
                                    "product_id": product,
                                    "price": price,
                                    "size": size,
                                    "side": side,
                                    "ts": ts,
                                }
                            ],
                            schema=TRADES_SCHEMA,
                        )
                    )
                    ticker_writer.upsert(_ticker_row(state, ts))
                    # Synthesize a book ladder around the real last-trade price.
                    for row in orderbook_rows(product, state.price, ts):
                        book_writer.upsert(row)
                    await trade_writer.flush()
                    await ticker_writer.flush()
                    await book_writer.flush()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 -- reconnect on any feed error
                await asyncio.sleep(2.0)
            finally:
                if ws is not None:
                    try:
                        await asyncio.to_thread(ws.close)
                    except Exception:  # noqa: BLE001
                        pass
    except asyncio.CancelledError:
        try:
            await trade_writer.flush()
            await ticker_writer.flush()
            await book_writer.flush()
        except Exception:  # noqa: BLE001
            pass
        raise


# --------------------------------------------------------------------------- #
# Coinbase "all tickers" firehose: every live product's ticker into Fluss.
# --------------------------------------------------------------------------- #


def fetch_all_coinbase_products(quote: str | None = None) -> list[str]:
    """Return every live, tradable Coinbase product id (optionally one quote ccy).

    Hits the public ``GET /products`` REST endpoint and keeps only products that
    are online and not trading-disabled. Set ``quote`` (e.g. ``"USD"``) to narrow
    the universe; ``None`` returns them all (hundreds of tickers).
    """
    import requests

    resp = requests.get(f"{COINBASE_REST_URL}/products", timeout=15)
    resp.raise_for_status()
    out: list[str] = []
    for p in resp.json():
        if p.get("status") != "online" or p.get("trading_disabled"):
            continue
        if quote and p.get("quote_currency") != quote:
            continue
        pid = p.get("id")
        if pid:
            out.append(pid)
    return sorted(out)


async def run_coinbase_ticker_feed(
    conn: "fluss.FlussConnection",
    products: Iterable[str] | None = None,
    *,
    stop_event: asyncio.Event | None = None,
    recv_timeout_s: float = 10.0,
    flush_interval_s: float = 0.5,
) -> None:
    """Subscribe to the Coinbase ``ticker`` channel for ALL products and upsert
    each into ``serving_ticker`` -- so every live ticker lands in Fluss.

    Updates are coalesced per product and flushed on a short timer to keep the
    write rate sane across hundreds of fast-moving products. Reconnects on any
    transport error so the firehose survives drops.
    """
    import websocket

    products = list(products) if products is not None else fetch_all_coinbase_products()
    ticker_table = await conn.get_table(TICKER_PATH)
    writer = ticker_table.new_upsert().create_writer()

    pending: dict[str, dict] = {}
    last_flush = time.perf_counter()

    def _subscribe(ws) -> None:
        # Chunk the (possibly several-hundred) product ids into modest frames.
        for i in range(0, len(products), 50):
            ws.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "product_ids": products[i : i + 50],
                        "channels": ["ticker"],
                    }
                )
            )

    async def _flush() -> None:
        nonlocal last_flush
        if pending:
            for row in pending.values():
                writer.upsert(row)
            await writer.flush()
            pending.clear()
        last_flush = time.perf_counter()

    try:
        while stop_event is None or not stop_event.is_set():
            ws = None
            try:
                ws = await asyncio.to_thread(
                    websocket.create_connection, COINBASE_WS_URL, timeout=recv_timeout_s
                )
                ws.settimeout(recv_timeout_s)
                _subscribe(ws)

                while stop_event is None or not stop_event.is_set():
                    try:
                        raw = await asyncio.to_thread(ws.recv)
                    except Exception:  # noqa: BLE001 -- recv timeout / drop
                        await _flush()
                        break
                    if not raw:
                        continue
                    try:
                        msg = json.loads(raw)
                    except (ValueError, TypeError):
                        continue
                    if msg.get("type") != "ticker":
                        continue  # skip "subscriptions" confirmations
                    pid = msg.get("product_id")
                    if not pid:
                        continue

                    def _f(value) -> float:
                        try:
                            return float(value)
                        except (TypeError, ValueError):
                            return 0.0

                    pending[pid] = {
                        "product_id": pid,
                        "last_price": _f(msg.get("price")),
                        "best_bid": _f(msg.get("best_bid")),
                        "best_ask": _f(msg.get("best_ask")),
                        "volume": _f(msg.get("volume_24h")),
                        "last_ts": _parse_coinbase_ts(msg.get("time")),
                    }
                    if time.perf_counter() - last_flush >= flush_interval_s:
                        await _flush()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 -- reconnect on any feed error
                await asyncio.sleep(2.0)
            finally:
                if ws is not None:
                    try:
                        await asyncio.to_thread(ws.close)
                    except Exception:  # noqa: BLE001
                        pass
    except asyncio.CancelledError:
        with contextlib.suppress(Exception):
            await _flush()
        raise


# --------------------------------------------------------------------------- #
# Feed selection / task factory used by the FastAPI app.
# --------------------------------------------------------------------------- #


def make_feed_task(
    conn: "fluss.FlussConnection",
    *,
    feed: str | None = None,
    products: Iterable[str] | None = None,
    stop_event: asyncio.Event | None = None,
) -> Awaitable[None]:
    """Return the coroutine for the configured feed (synthetic by default).

    ``coinbase`` is only used when explicitly requested; everything else falls
    back to the synthetic feed so deployments without internet keep working.
    """
    feed = (feed or get_feed()).lower()

    if feed == "coinbase-tickers":
        # Firehose: ALL Coinbase products' tickers (ignores the product list).
        ticker_products = list(products) if products is not None else None
        return run_coinbase_ticker_feed(conn, ticker_products, stop_event=stop_event)

    product_list = list(products) if products is not None else get_products()
    if feed == "coinbase":
        return run_coinbase_feed(conn, product_list, stop_event=stop_event)
    return run_synthetic_feed(conn, product_list, stop_event=stop_event)


# --------------------------------------------------------------------------- #
# Standalone runner.
# --------------------------------------------------------------------------- #


async def _main_async(feed: str, duration: float, products: list[str] | None) -> None:
    """Connect, ensure tables and run the chosen feed for ``duration`` seconds."""
    print(f"Connecting to Fluss at {get_bootstrap()} ...")
    conn = await connect_with_retry()
    admin = conn.get_admin()  # sync
    try:
        await ensure_tables(admin, recreate=True)
        scope = "ALL live Coinbase tickers" if products is None else f"products {products}"
        print(f"Tables ready. Running '{feed}' feed for {duration:.0f}s over {scope} ...")
        stop_event = asyncio.Event()
        task = asyncio.create_task(
            make_feed_task(conn, feed=feed, products=products, stop_event=stop_event)
        )
        deadline = time.perf_counter() + duration
        while time.perf_counter() < deadline and not task.done():
            await asyncio.sleep(0.5)
        stop_event.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        print("Feed stopped.")
    finally:
        conn.close()  # sync


def main() -> None:
    """CLI entrypoint: ``python -m serving.producer --feed synthetic``."""
    parser = argparse.ArgumentParser(description="Fluss serving-layer feed producer.")
    parser.add_argument(
        "--feed",
        choices=("synthetic", "coinbase", "coinbase-tickers"),
        default=get_feed(),
        help=(
            "Feed to run (default from SERVING_FEED, else 'synthetic'). "
            "'coinbase-tickers' streams every live Coinbase ticker into Fluss."
        ),
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=30.0,
        help="How long to run the feed, in seconds (default 30).",
    )
    parser.add_argument(
        "--products",
        default=os.environ.get("SERVING_PRODUCTS", ""),
        help="Comma-separated product ids (defaults to the contract universe).",
    )
    args = parser.parse_args()

    if args.products.strip():
        products = [p.strip() for p in args.products.split(",") if p.strip()]
    elif args.feed == "coinbase-tickers":
        products = None  # None -> discover and stream ALL live Coinbase tickers
    elif args.feed == "coinbase":
        products = ["BTC-USD", "ETH-USD"]
    else:
        products = get_products()

    asyncio.run(_main_async(args.feed, args.duration, products))


if __name__ == "__main__":
    main()
