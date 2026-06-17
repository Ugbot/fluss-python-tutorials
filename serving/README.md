# Fluss Serving Layer

A small **FastAPI** application that serves live market data on top of
[Apache Fluss](https://fluss.apache.org/). It exposes a REST + WebSocket API and
a dependency-free web dashboard, and it keeps Fluss fed with a built-in
producer (a synthetic random-walk simulator by default, or the live Coinbase
public feed). It is the last hop of the tutorial stack: notebook **15** and the
dashboard both talk to the same two tables through this service.

## What it is

* `app.py` — the FastAPI app (`serving.app:app`). Connects to Fluss with
  retry/backoff, creates the contract tables, waits for bucket leaders, starts
  the background producer and serves the API + dashboard.
* `producer.py` — the synthetic and Coinbase feed coroutines, plus the shared
  table schemas and bootstrap helpers. Also runnable standalone.
* `static/index.html` — a self-contained dark-theme dashboard (vanilla
  HTML/CSS/JS, no build step): ticker cards, a canvas sparkline and a live trade
  tape over WebSocket.
* `static/orderbook.html` — a second dashboard page (`GET /orderbook`): a live
  bid/ask **order book** ladder with depth bars plus a cumulative market-depth
  chart, driven by order-book snapshots over WebSocket.

The **synthetic feed is the default** and needs no internet access.

## Serving contract

Database `fluss`, three tables owned by this service:

| Table | Kind | Columns |
| --- | --- | --- |
| `fluss.serving_trades` | log (append) | `trade_id int64`, `product_id string`, `price float64`, `size float64`, `side string`, `ts timestamp(us, UTC)` |
| `fluss.serving_ticker` | primary key (`product_id`) | `product_id string`, `last_price float64`, `best_bid float64`, `best_ask float64`, `volume float64`, `last_ts timestamp(us, UTC)` |
| `fluss.serving_orderbook` | primary key (`product_id`, `side`, `level`) | `product_id string`, `side string`, `level int32`, `price float64`, `size float64`, `ts timestamp(us, UTC)` |

Trades are read with a log scanner; the ticker and the order book (PK tables)
are read via lookup. The order book is a fixed `2 × 10`-level ladder per product
whose rows are continuously overwritten in place — a live materialized view of
the book. (Real exchange L2 feeds need authentication, so the ladder is
synthesized around the current mid; see `producer.orderbook_rows`.)

## Architecture

```mermaid
flowchart LR
  subgraph Producer["Background producer (asyncio task)"]
    SYN["Synthetic random walk\n(default, no internet)"]
    CB["Coinbase matches WS\n(SERVING_FEED=coinbase)"]
  end

  subgraph Fluss["Apache Fluss cluster"]
    LOG[("serving_trades\nlog table")]
    PK[("serving_ticker\nPK table")]
    OB[("serving_orderbook\nPK table")]
  end

  subgraph App["FastAPI app (uvicorn)"]
    REST["REST: /api/ticker/{p}\n/api/trades/{p}\n/api/orderbook/{p}"]
    WS["WebSocket:\n/api/ws/trades/{p}\n/api/ws/orderbook/{p}"]
    UI["Dashboards\nGET / and /orderbook"]
  end

  Browser["Dashboards / Notebook 15"]

  SYN -->|append + upsert| LOG
  SYN -->|upsert| PK
  SYN -->|upsert ladder| OB
  CB -->|append + upsert| LOG
  CB -->|upsert| PK
  CB -->|upsert ladder| OB
  LOG -->|log scan / poll| REST
  LOG -->|poll new offsets| WS
  PK -->|lookup| REST
  OB -->|lookup| REST
  OB -->|snapshot| WS
  REST --> Browser
  WS --> Browser
  UI --> Browser
```

## Endpoints

| Method | Path | Description |
| --- | --- | --- |
| GET | `/` | The live-tape dashboard (`static/index.html`). |
| GET | `/orderbook` | The order-book dashboard (`static/orderbook.html`). |
| GET | `/api/health` | `{"status":"ok","bootstrap":...,"products":[...]}`. |
| GET | `/api/products` | `{"products":[...]}`. |
| GET | `/api/ticker/{product}` | Current ticker row, or HTTP 404 if unknown. |
| GET | `/api/trades/{product}?limit=50` | Newest `limit` trades for the product (newest first). |
| GET | `/api/orderbook/{product}` | Current book: `{bids, asks, best_bid, best_ask, mid, spread}` (bids/asks best-first), or HTTP 404. |
| WS | `/api/ws/trades/{product}` | Streams only **new** trades as JSON `{trade_id, product_id, price, size, side, ts}`. |
| WS | `/api/ws/orderbook/{product}` | Streams full order-book **snapshots** (~2/sec): `{product_id, bids, asks, best_bid, best_ask, mid, spread}`. |

All timestamps in JSON are ISO 8601 strings (`ts.isoformat()`).

## Configuration

| Env var | Default | Meaning |
| --- | --- | --- |
| `FLUSS_BOOTSTRAP_SERVERS` | `coordinator-server:9123` | Fluss bootstrap address. |
| `SERVING_FEED` | `synthetic` | `synthetic` (default, offline) or `coinbase` (live, needs internet). |
| `SERVING_PRODUCTS` | `ACME,GLOBEX,INITECH` | Product universe for the synthetic feed. |

## Running in the compose stack

The `serving` service in `docker/docker-compose.yml` reuses the notebook image
(which already has `fastapi` + `uvicorn`), mounts this directory and runs
`uvicorn serving.app:app`:

```bash
cd docker
docker compose up -d --build      # or: podman compose up -d --build
open http://localhost:8000        # dashboard
```

Switch the feed by setting `SERVING_FEED=coinbase` on the `serving` service.
The default `synthetic` feed works with no internet.

## Running standalone

From the repository root (so `--app-dir .` makes `serving` importable):

```bash
uvicorn serving.app:app --app-dir . --host 0.0.0.0 --port 8000
```

Or feed Fluss without the API, for a fixed duration:

```bash
python -m serving.producer --feed synthetic --duration 30
python -m serving.producer --feed coinbase  --duration 60 --products BTC-USD,ETH-USD
# equivalently: python serving/producer.py --feed synthetic --duration 30
```
