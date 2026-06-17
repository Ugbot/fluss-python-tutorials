# Awesome Apache Fluss — Python Tutorials & Examples

[![Apache Fluss](https://img.shields.io/badge/Apache-Fluss%20(incubating)-2e7d32)](https://fluss.apache.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Python client](https://img.shields.io/badge/pyfluss-0.1.0-3776ab)](https://pypi.org/project/pyfluss/)

> A curated **awesome list** for [Apache Fluss](https://fluss.apache.org) (incubating) — the streaming storage layer built on Apache Arrow — plus a hands-on, fully runnable **Python + Jupyter** getting-started tutorial you can spin up with one command.

Fluss is a streaming storage built for real-time analytics. It stores data
Arrow-native, bridges streaming and the lakehouse, and integrates with Flink,
Spark, and (via the new native clients) Python, Rust, and C++.

---

## 🚀 Quickstart — the whole thing in one command

The tutorial ships with a Docker/Podman stack: a single-node Fluss cluster plus
a Jupyter Lab with the `pyfluss` driver and the full data stack
(pandas / Polars / DuckDB / scikit-learn / matplotlib) preinstalled.

```bash
git clone https://github.com/Ugbot/fluss-python-tutorials.git
cd fluss-python-tutorials/docker
docker compose up -d --build        # or: podman compose up -d --build
```

Then open **<http://localhost:8888>** (no token) and run
the **speedrun** notebook `work/notebooks/00_quickstart_speedrun.ipynb`, then work
through the numbered series below.

Tear down with `docker compose down -v`. Full details, ports, and the
networking notes are in [`docker/README.md`](docker/README.md).

---

## 🧭 Zero → Hero learning path

A guided, progressive series of Jupyter notebooks. Start at the speedrun for the
10-minute tour, then climb the path. Every notebook runs against the live
cluster with the real `pyfluss` driver, has Mermaid diagrams + documentation
links in its explainer cells, and generates all its data with Faker.

```mermaid
flowchart LR
    S[00 · Speedrun] --> A
    subgraph Z["Zero → One — foundations"]
        A[01 · What is Fluss?] --> B[02 · Log tables] --> C[03 · Primary-key tables] --> D[04 · DataFrames & Arrow]
    end
    subgraph H["One → Hundred — scaling"]
        E[05 · Streaming & polling] --> F[06 · Partitions & buckets] --> G[07 · Projection & performance]
    end
    subgraph T["Applied tracks"]
        T1[08 · Data Ops] 
        T2[09 · Machine Learning]
        T3[10 · Real-time app]
    end
    subgraph R["Real-world data · Coinbase"]
        R1[11 · REST ingest] --> R2[12 · Live stream] --> R3[13 · Analytics + ML] --> R4[14 · Log + live OHLC]
    end
    SERVE[15 · FastAPI serving<br/>REST + WebSocket]
    D --> E
    G --> T1 & T2 & T3
    T3 --> R1
    R4 --> SERVE
```

| # | Notebook | You'll learn |
| --- | --- | --- |
| 00 | [`00_quickstart_speedrun.ipynb`](notebooks/00_quickstart_speedrun.ipynb) | The 10-minute tour: connect → push → pull → upsert → loop |
| | **Zero → One — foundations** | |
| 01 | [`01_what_is_fluss.ipynb`](notebooks/01_what_is_fluss.ipynb) | What Fluss is, the architecture, log vs primary-key tables |
| 02 | [`02_log_tables.ipynb`](notebooks/02_log_tables.ipynb) | Append-only streams: write three ways, offsets, scan back |
| 03 | [`03_primary_key_tables.ipynb`](notebooks/03_primary_key_tables.ipynb) | Mutable state: upsert, lookup, delete, partial updates |
| 04 | [`04_dataframes_and_arrow.ipynb`](notebooks/04_dataframes_and_arrow.ipynb) | The Arrow bridge: zero-copy to pandas, Polars, DuckDB |
| | **One → Hundred — scaling** | |
| 05 | [`05_streaming_and_polling.ipynb`](notebooks/05_streaming_and_polling.ipynb) | Continuous polling, offsets, incremental consumption |
| 06 | [`06_partitioning_and_buckets.ipynb`](notebooks/06_partitioning_and_buckets.ipynb) | Scaling out with buckets and partitions |
| 07 | [`07_projection_and_performance.ipynb`](notebooks/07_projection_and_performance.ipynb) | Projection pushdown + real benchmarks (matplotlib) |
| | **Applied tracks — pick your adventure** | |
| 08 | [`08_track_data_operations.ipynb`](notebooks/08_track_data_operations.ipynb) | **Data Ops:** a bronze → silver → gold medallion pipeline |
| 09 | [`09_track_machine_learning.ipynb`](notebooks/09_track_machine_learning.ipynb) | **ML Ops:** Fluss as a feature store + scikit-learn training & inference |
| 10 | [`10_track_general_realtime_app.ipynb`](notebooks/10_track_general_realtime_app.ipynb) | **Real-time app:** a live leaderboard |
| | **Real-world data — live Coinbase market data** | |
| 11 | [`11_coinbase_rest_ingest.ipynb`](notebooks/11_coinbase_rest_ingest.ipynb) | Ingest real OHLCV candles from the Coinbase REST API, then analyze & chart |
| 12 | [`12_coinbase_streaming.ipynb`](notebooks/12_coinbase_streaming.ipynb) | Stream **live trades** from the Coinbase WebSocket feed into Fluss |
| 13 | [`13_coinbase_analytics_ml.ipynb`](notebooks/13_coinbase_analytics_ml.ipynb) | Crypto analytics + an ML price-direction model on real candles |
| 14 | [`14_log_and_live_ohlc.ipynb`](notebooks/14_log_and_live_ohlc.ipynb) | **Capstone:** one live stream → an append-only **log** + continuously-upserted **OHLC candles** & **ticker** PK tables, with a hand-drawn candlestick chart |
| | **Serving layer — FastAPI over Fluss** | |
| 15 | [`15_serving_with_fastapi.ipynb`](notebooks/15_serving_with_fastapi.ipynb) | Serve Fluss over HTTP: **REST** (PK lookup + log tail) and a **WebSocket** stream, demonstrated against the live serving app |

> 💡 Notebooks 11–14 hit the **live Coinbase public API** (no key required) — they need an internet connection and their results vary with the market.

## 🌐 Serving layer & mini dashboard

The [`serving/`](serving/) directory is a [FastAPI](https://fastapi.tiangolo.com/)
app that puts an HTTP/WebSocket layer over Fluss — the "front end" half of the
stack. The compose stack runs it automatically:

```bash
cd docker && docker compose up -d --build   # starts the cluster, Jupyter, AND the serving app
open http://localhost:8000                   # live dashboard
```

Three pages, all backed by Fluss:

- **Live Tape** (`/`) — ticker cards, a live trade tape and a price sparkline.
- **Order Book** (`/orderbook`) — a live bid/ask ladder with depth bars and a
  cumulative market-depth chart.
- **Charts** (`/charts`) — a **scroll/zoomable** historical candlestick chart
  with SMA/EMA overlays, a volume strip and an **RSI(14)** panel, over both
  **real Coinbase** series (BTC-USD, ETH-USD, hourly candles backfilled from the
  public API) and the **synthetic** products.

Under the hood: **REST** endpoints backed by PK lookups (`/api/ticker/{p}`,
`/api/orderbook/{p}`) and log scans (`/api/trades/{p}`, `/api/candles/{p}`),
plus **WebSocket** streams (`/api/ws/trades/{p}`, `/api/ws/orderbook/{p}`) off
Fluss logs and tables. A built-in producer feeds synthetic market data by
default (`SERVING_FEED=coinbase` switches the live trade feed to Coinbase).
Details in [`serving/README.md`](serving/README.md).

Plus standalone scripts: [`examples/log_table_quickstart.py`](examples/log_table_quickstart.py)
and [`examples/pk_table_quickstart.py`](examples/pk_table_quickstart.py); a prose
companion in [`tutorials/getting-started.md`](tutorials/getting-started.md); and
the [`docker/`](docker/) stack.

Everything uses the **real** [`pyfluss`](https://clients.fluss.apache.org/)
driver against a real cluster — no mocks, no stubs. Demo data is generated with
[Faker](https://faker.readthedocs.io/), never hardcoded.

---

## ✨ Awesome Fluss

A curated list of Apache Fluss resources.

### Official

- [Apache Fluss website](https://fluss.apache.org) — project home, blog, docs
- [Documentation](https://fluss.apache.org/docs/) — concepts, deployment, engine guides
- [`apache/fluss`](https://github.com/apache/fluss) — main repository (server + Java client + Flink connector)
- [Fluss blog](https://fluss.apache.org/blog/) — release notes and deep dives

### Clients

- [Fluss Clients docs](https://clients.fluss.apache.org/) — Python, Rust, C++, and Java side by side
- [`apache/fluss-rust`](https://github.com/apache/fluss-rust) — Rust client + the Python (`pyfluss`) and C++ bindings
- [`pyfluss` on PyPI](https://pypi.org/project/pyfluss/) — `pip install pyfluss`
- [Python user guide](https://clients.fluss.apache.org/user-guide/python/installation) — install, configuration, log/PK/partitioned table examples
- [Announcing the Rust, Python & C++ clients 0.1.0](https://fluss.apache.org/blog/fluss_rust_client_release/)
- [Java client deep dive](https://fluss.apache.org/blog/fluss-java-client/)

### Engines & connectors

- [Apache Flink integration](https://fluss.apache.org/docs/quickstart/flink/) — real-time analytics with Flink SQL
- [Streaming lakehouse with Paimon](https://fluss.apache.org/docs/quickstart/lakehouse/) — tier Fluss into a lakehouse
- Apache Spark and StarRocks integrations (see the docs for current status)

### Articles & talks

- [Apache Fluss: Redefining Streaming Storage (Alibaba Cloud)](https://www.alibabacloud.com/blog/fluss-redefining-streaming-storage-for-real-time-data-analytics-and-ai_602412)
- [Understanding Apache Fluss — Jack Vanlightly](https://jack-vanlightly.com/blog/2025/9/2/understanding-apache-fluss)
- [Primary Key Tables: Unifying Log and Cache for Streaming](https://fluss.apache.org/blog/pk-key-tables-log-cache-streaming/)

### Deploy

- [Deploying with Docker](https://fluss.apache.org/docs/install-deploy/deploying-with-docker/)
- [Deploying with Helm](https://fluss.apache.org/docs/next/install-deploy/deploying-with-helm/)

---

## The Python driver in 30 seconds

```python
import asyncio, pyarrow as pa, fluss

async def main():
    conn = await fluss.FlussConnection.create(
        fluss.Config({"bootstrap.servers": "localhost:9123"})
    )
    admin = conn.get_admin()
    path = fluss.TablePath("fluss", "events")
    schema = fluss.Schema(pa.schema([
        pa.field("id", pa.int32()),
        pa.field("name", pa.string()),
    ]))
    await admin.create_table(path, fluss.TableDescriptor(schema), ignore_if_exists=True)

    table = await conn.get_table(path)
    writer = table.new_append().create_writer()
    writer.append({"id": 1, "name": "Alice"})
    await writer.flush()

    scanner = await table.new_scan().create_record_batch_log_scanner()
    scanner.subscribe_buckets({0: fluss.EARLIEST_OFFSET})
    print(await scanner.to_pandas())
    await conn.close()

asyncio.run(main())
```

---

## Contributing

Issues and PRs welcome — new tutorials, more client-language examples, and
additions to the awesome list above. This project is not affiliated with the
Apache Software Foundation; "Apache Fluss" and "Apache Flink" are trademarks of
the ASF.

## License

[Apache License 2.0](LICENSE).
