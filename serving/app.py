"""FastAPI serving layer over Apache Fluss.

This is a synchronous-uvicorn ASGI app (its own event loop, separate from the
Jupyter kernel) that exposes a small REST + WebSocket API and a static
dashboard on top of two Fluss tables defined by the serving contract:

* ``fluss.serving_trades`` -- an append-only log of individual trades.
* ``fluss.serving_ticker`` -- a primary-key table of per-product rolling state.

On startup the app connects to Fluss with retry/backoff, creates both tables
(idempotently), waits for bucket leaders and launches a background producer
(synthetic by default, Coinbase optionally) that keeps the tables fed. Run it
with::

    uvicorn serving.app:app --app-dir . --host 0.0.0.0 --port 8000

See ``serving/README.md`` for the full endpoint table and architecture.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import fluss

from serving import producer
from serving.producer import (
    BUCKET_COUNT,
    CANDLES_PATH,
    ORDERBOOK_LEVELS,
    ORDERBOOK_PATH,
    TICKER_PATH,
    TRADES_PATH,
)

# Resolve static assets relative to this file so the app works from any CWD.
HERE = Path(__file__).resolve().parent
STATIC_DIR = HERE / "static"
INDEX_HTML = STATIC_DIR / "index.html"
ORDERBOOK_HTML = STATIC_DIR / "orderbook.html"
CHARTS_HTML = STATIC_DIR / "charts.html"


# --------------------------------------------------------------------------- #
# Helpers shared by the REST and WebSocket handlers.
# --------------------------------------------------------------------------- #


def _iso(value: Any) -> str | None:
    """Render a timestamp-ish value as an ISO 8601 string (UTC-aware)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        # pyarrow scalars / pandas Timestamps both expose as_py / to_pydatetime.
        as_py = getattr(value, "as_py", None)
        if callable(as_py):
            value = as_py()
        if isinstance(value, datetime):
            dt = value
        else:
            return str(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _trade_from_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalise a trades-table row (Arrow ``to_pylist`` dict) into JSON shape."""
    return {
        "trade_id": int(row["trade_id"]),
        "product_id": row["product_id"],
        "price": float(row["price"]),
        "size": float(row["size"]),
        "side": row["side"],
        "ts": _iso(row["ts"]),
    }


async def _read_trades(
    app: FastAPI, product_id: str, limit: int
) -> list[dict[str, Any]]:
    """Scan the trades log tail, filter by product, return the newest ``limit`` rows.

    The producer appends continuously, so we must NOT chase a moving end:
    ``to_arrow`` / draining "until empty" would never terminate. Instead we
    snapshot the current latest offsets, subscribe a *bounded* window before
    them, and read exactly that fixed slice. The blocking ``poll_arrow`` calls
    run in a worker thread so the event loop stays responsive.
    """
    table = app.state.trades_table
    admin = app.state.admin
    num_buckets = app.state.num_buckets

    # Snapshot the end of the log so the read is bounded and deterministic.
    latest = await admin.list_offsets(
        TRADES_PATH,
        bucket_ids=list(range(num_buckets)),
        offset_spec=fluss.OffsetSpec.latest(),
    )
    # Read at most WINDOW records per bucket before the snapshot end -- plenty to
    # surface the newest `limit` trades for any one product.
    window = max(limit * 20, 200)
    starts = {b: max(0, off - window) for b, off in latest.items()}
    expected = sum(off - starts[b] for b, off in latest.items())
    if expected <= 0:
        return []

    scanner = await table.new_scan().create_record_batch_log_scanner()
    scanner.subscribe_buckets(starts)

    collected: list[dict[str, Any]] = []
    try:
        read = 0
        polls = 0
        # Terminates: `expected` is finite, and the poll cap is a safety net.
        while read < expected and polls < 50:
            polls += 1
            batch = await asyncio.to_thread(scanner.poll_arrow, 300)
            if batch is None or batch.num_rows == 0:
                continue
            read += batch.num_rows
            for row in batch.to_pylist():
                if row.get("product_id") == product_id:
                    collected.append(_trade_from_row(row))
    finally:
        for b in starts:
            with contextlib.suppress(Exception):
                scanner.unsubscribe(b)

    collected.sort(key=lambda r: (r["ts"] or "", r["trade_id"]), reverse=True)
    return collected[:limit]


async def _read_orderbook(app: FastAPI, product_id: str) -> dict[str, Any]:
    """Read the current order book for ``product_id`` via PK lookups.

    The book is a fixed ladder keyed by ``(product_id, side, level)``, so we look
    up ``ORDERBOOK_LEVELS`` rows per side. Bids are returned best-first
    (descending price); asks best-first (ascending price). Derived ``best_bid``,
    ``best_ask``, ``mid`` and ``spread`` are included for convenience.
    """
    lookuper = app.state.orderbook_lookuper
    levels = ORDERBOOK_LEVELS

    async def side_levels(side: str) -> list[dict[str, float]]:
        out: list[dict[str, float]] = []
        for level in range(levels):
            row = await lookuper.lookup(
                {"product_id": product_id, "side": side, "level": level}
            )
            if row is not None:
                out.append(
                    {
                        "level": int(row["level"]),
                        "price": float(row["price"]),
                        "size": float(row["size"]),
                    }
                )
        return out

    bids = await side_levels("bid")
    asks = await side_levels("ask")
    bids.sort(key=lambda r: r["price"], reverse=True)
    asks.sort(key=lambda r: r["price"])

    best_bid = bids[0]["price"] if bids else None
    best_ask = asks[0]["price"] if asks else None
    mid = (best_bid + best_ask) / 2 if best_bid and best_ask else None
    spread = (best_ask - best_bid) if best_bid and best_ask else None
    return {
        "product_id": product_id,
        "bids": bids,
        "asks": asks,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "mid": mid,
        "spread": spread,
    }


async def _read_candles(
    app: FastAPI, product_id: str, limit: int
) -> list[dict[str, Any]]:
    """Read historical candles for ``product_id`` (oldest first, last ``limit``).

    The candle log is seeded once and not appended to live, so a snapshot read is
    bounded and safe. We scan all buckets up to the snapshot end, filter by
    product and sort by candle open time.
    """
    table = app.state.candles_table
    admin = app.state.admin
    num_buckets = app.state.candles_buckets

    latest = await admin.list_offsets(
        CANDLES_PATH,
        bucket_ids=list(range(num_buckets)),
        offset_spec=fluss.OffsetSpec.latest(),
    )
    expected = sum(latest.values())
    if expected <= 0:
        return []

    scanner = await table.new_scan().create_record_batch_log_scanner()
    scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})

    candles: list[dict[str, Any]] = []
    try:
        read = 0
        polls = 0
        while read < expected and polls < 400:
            polls += 1
            batch = await asyncio.to_thread(scanner.poll_arrow, 300)
            if batch is None or batch.num_rows == 0:
                continue
            read += batch.num_rows
            for row in batch.to_pylist():
                if row.get("product_id") != product_id:
                    continue
                candles.append(
                    {
                        "t": int(row["bucket_start"]),
                        "open": float(row["open"]),
                        "high": float(row["high"]),
                        "low": float(row["low"]),
                        "close": float(row["close"]),
                        "volume": float(row["volume"]),
                        "source": row.get("source"),
                    }
                )
    finally:
        for b in range(num_buckets):
            with contextlib.suppress(Exception):
                scanner.unsubscribe(b)

    candles.sort(key=lambda c: c["t"])
    return candles[-limit:]


# --------------------------------------------------------------------------- #
# Lifespan: connect, create tables, start producer, tear down cleanly.
# --------------------------------------------------------------------------- #


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage the Fluss connection and the background producer task."""
    bootstrap = producer.get_bootstrap()
    feed = producer.get_feed()
    products = producer.get_products()

    # Connect with retry -- the cluster may still be starting.
    conn = await producer.connect_with_retry(bootstrap)
    admin = conn.get_admin()  # sync
    await producer.ensure_tables(admin, recreate=False)

    trades_table = await conn.get_table(TRADES_PATH)
    ticker_table = await conn.get_table(TICKER_PATH)
    orderbook_table = await conn.get_table(ORDERBOOK_PATH)
    candles_table = await conn.get_table(CANDLES_PATH)
    trades_info = await admin.get_table_info(TRADES_PATH)
    candles_info = await admin.get_table_info(CANDLES_PATH)

    app.state.conn = conn
    app.state.admin = admin
    app.state.trades_table = trades_table
    app.state.ticker_table = ticker_table
    app.state.orderbook_table = orderbook_table
    app.state.candles_table = candles_table
    app.state.num_buckets = trades_info.num_buckets or BUCKET_COUNT
    app.state.candles_buckets = candles_info.num_buckets or BUCKET_COUNT
    app.state.bootstrap = bootstrap
    app.state.feed = feed
    app.state.products = products
    app.state.real_products = producer.get_real_products()
    # Single shared lookupers are fine for concurrent reads.
    app.state.ticker_lookuper = ticker_table.new_lookup().create_lookuper()
    app.state.orderbook_lookuper = orderbook_table.new_lookup().create_lookuper()

    # Data-source map for the dashboards: the synthetic feed products are
    # "synthetic"; if the all-tickers firehose is on, every discovered Coinbase
    # product is "real". This is what makes the UI's synthetic-vs-real labelling
    # authoritative (the frontend never has to guess).
    feed_real = feed in ("coinbase", "coinbase-tickers")
    product_kinds: dict[str, str] = {p: ("real" if feed_real else "synthetic") for p in products}
    app.state.ingest_all_tickers = os.environ.get(
        "SERVING_INGEST_ALL_TICKERS", ""
    ).strip().lower() in ("1", "true", "yes", "on")

    # Seed the candle history once (real Coinbase backfill + synthetic sim) if
    # the table is empty. On a restart against a live cluster the data persists,
    # so we skip re-seeding.
    candle_offsets = await admin.list_offsets(
        CANDLES_PATH,
        bucket_ids=list(range(app.state.candles_buckets)),
        offset_spec=fluss.OffsetSpec.latest(),
    )
    if sum(candle_offsets.values()) == 0:
        real_n = await producer.backfill_real_candles(conn)
        syn_n = await producer.seed_synthetic_candles(conn)
        print(f"[candles] seeded: real={real_n} synthetic={syn_n}")

    stop_event = asyncio.Event()
    app.state.stop_event = stop_event
    producer_task = asyncio.create_task(
        producer.make_feed_task(
            conn, feed=feed, products=products, stop_event=stop_event
        ),
        name="serving-producer",
    )
    app.state.producer_task = producer_task

    # Optional firehose: ingest EVERY live Coinbase ticker into serving_ticker,
    # alongside whatever the main feed is doing. Opt-in (needs internet) so the
    # offline synthetic default keeps working.
    ticker_task = None
    if app.state.ingest_all_tickers:
        try:
            all_real = await asyncio.to_thread(producer.fetch_all_coinbase_products)
        except Exception as exc:  # noqa: BLE001 -- network optional
            all_real = []
            print(f"[tickers] firehose discovery failed: {exc}")
        if all_real:
            for pid in all_real:
                product_kinds[pid] = "real"
            print(f"[tickers] firehose: streaming {len(all_real)} Coinbase tickers")
            ticker_task = asyncio.create_task(
                producer.run_coinbase_ticker_feed(conn, all_real, stop_event=stop_event),
                name="serving-ticker-firehose",
            )
    app.state.ticker_task = ticker_task
    app.state.product_kinds = product_kinds

    try:
        yield
    finally:
        stop_event.set()
        for task in (producer_task, ticker_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        conn.close()  # sync


app = FastAPI(title="Fluss Serving Layer", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --------------------------------------------------------------------------- #
# Static dashboard.
# --------------------------------------------------------------------------- #

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def index() -> FileResponse:
    """Serve the live-trades dashboard page."""
    return FileResponse(str(INDEX_HTML))


@app.get("/orderbook", include_in_schema=False)
async def orderbook_page() -> FileResponse:
    """Serve the order-book dashboard page."""
    return FileResponse(str(ORDERBOOK_HTML))


@app.get("/charts", include_in_schema=False)
async def charts_page() -> FileResponse:
    """Serve the historical charts page (candles + indicators)."""
    return FileResponse(str(CHARTS_HTML))


# --------------------------------------------------------------------------- #
# REST API.
# --------------------------------------------------------------------------- #


@app.get("/api/health")
async def health() -> dict[str, Any]:
    """Liveness probe plus feed/data-source context for the dashboards."""
    return {
        "status": "ok",
        "bootstrap": getattr(app.state, "bootstrap", producer.get_bootstrap()),
        "feed": getattr(app.state, "feed", producer.get_feed()),
        "ingest_all_tickers": bool(getattr(app.state, "ingest_all_tickers", False)),
        "products": list(getattr(app.state, "products", producer.get_products())),
    }


@app.get("/api/products")
async def products() -> dict[str, Any]:
    """Return the live-ticker product universe and each product's data source.

    ``kinds`` maps each product id to ``"synthetic"`` or ``"real"`` so the
    dashboards can label the data source authoritatively instead of guessing.
    """
    kinds = dict(getattr(app.state, "product_kinds", {}))
    if not kinds:
        kinds = {p: "synthetic" for p in getattr(app.state, "products", producer.get_products())}
    return {
        "products": sorted(kinds),
        "kinds": kinds,
        "feed": getattr(app.state, "feed", producer.get_feed()),
    }


@app.get("/api/ticker/{product}")
async def ticker(product: str) -> JSONResponse:
    """Look up the current ticker row for ``product`` (404 if unknown)."""
    lookuper = app.state.ticker_lookuper
    row = await lookuper.lookup({"product_id": product})
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown product '{product}'")
    return JSONResponse(
        {
            "product_id": row["product_id"],
            "last_price": float(row["last_price"]),
            "best_bid": float(row["best_bid"]),
            "best_ask": float(row["best_ask"]),
            "volume": float(row["volume"]),
            "last_ts": _iso(row["last_ts"]),
        }
    )


@app.get("/api/trades/{product}")
async def trades(
    product: str,
    limit: int = Query(default=50, ge=1, le=1000),
) -> dict[str, Any]:
    """Return the newest ``limit`` trades for ``product`` (newest first)."""
    rows = await _read_trades(app, product, limit)
    return {"product_id": product, "trades": rows}


@app.get("/api/orderbook/{product}")
async def orderbook(product: str) -> dict[str, Any]:
    """Return the current order book (bids + asks ladder) for ``product``.

    Backed by primary-key lookups against ``serving_orderbook`` -- each call
    reads the latest state of the fixed price ladder.
    """
    book = await _read_orderbook(app, product)
    if not book["bids"] and not book["asks"]:
        raise HTTPException(status_code=404, detail=f"no order book for '{product}'")
    return book


@app.get("/api/chart-products")
async def chart_products() -> dict[str, Any]:
    """Products that have candle history, split into real vs synthetic."""
    return {
        "real": list(getattr(app.state, "real_products", producer.get_real_products())),
        "synthetic": list(getattr(app.state, "products", producer.get_products())),
    }


@app.get("/api/candles/{product}")
async def candles(
    product: str,
    limit: int = Query(default=1000, ge=1, le=5000),
) -> dict[str, Any]:
    """Return historical OHLCV candles for ``product`` (oldest first)."""
    rows = await _read_candles(app, product, limit)
    if not rows:
        raise HTTPException(status_code=404, detail=f"no candles for '{product}'")
    return {
        "product_id": product,
        "granularity": producer.CANDLE_GRANULARITY,
        "source": rows[0].get("source"),
        "candles": rows,
    }


# --------------------------------------------------------------------------- #
# WebSocket: stream only NEW trades for a product.
# --------------------------------------------------------------------------- #


@app.websocket("/api/ws/trades/{product}")
async def ws_trades(websocket: WebSocket, product: str) -> None:
    """Stream new trades for ``product`` as they arrive.

    The scanner subscribes at the *latest* offsets so only trades produced after
    the socket opens are sent. ``poll_arrow`` is blocking, so it runs in a worker
    thread to keep the event loop free.
    """
    await websocket.accept()

    table = app.state.trades_table
    admin = app.state.admin
    num_buckets = app.state.num_buckets
    bucket_ids = list(range(num_buckets))

    scanner = None
    try:
        scanner = await table.new_scan().create_record_batch_log_scanner()
        latest = await admin.list_offsets(
            TRADES_PATH, bucket_ids=bucket_ids, offset_spec=fluss.OffsetSpec.latest()
        )
        scanner.subscribe_buckets(latest)

        while True:
            batch = await asyncio.to_thread(scanner.poll_arrow, 800)
            if batch is None or batch.num_rows == 0:
                continue
            for row in batch.to_pylist():
                if row.get("product_id") != product:
                    continue
                await websocket.send_json(_trade_from_row(row))
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001 -- never crash the worker on a bad socket
        with contextlib.suppress(Exception):
            await websocket.close()
    finally:
        if scanner is not None:
            for b in bucket_ids:
                with contextlib.suppress(Exception):
                    scanner.unsubscribe(b)


@app.websocket("/api/ws/orderbook/{product}")
async def ws_orderbook(websocket: WebSocket, product: str) -> None:
    """Stream order-book snapshots for ``product`` a few times per second.

    The book is a small fixed ladder, so rather than diffing we just re-read the
    current state (via PK lookups) on a timer and push a full snapshot. This
    keeps the client simple: every message is a complete, render-ready book.
    """
    await websocket.accept()
    try:
        while True:
            book = await _read_orderbook(app, product)
            await websocket.send_json(book)
            await asyncio.sleep(0.5)
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001 -- never crash the worker on a bad socket
        with contextlib.suppress(Exception):
            await websocket.close()
