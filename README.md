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
a Jupyter Lab with the `pyfluss` driver and the pandas / Polars / DuckDB stack
preinstalled.

```bash
git clone https://github.com/Ugbot/fluss-python-tutorials.git
cd fluss-python-tutorials/docker
docker compose up -d --build        # or: podman compose up -d --build
```

Then open **<http://localhost:8888>** (no token) and run
`work/notebooks/01_getting_started_with_fluss.ipynb`.

Tear down with `docker compose down -v`. Full details, ports, and the
networking notes are in [`docker/README.md`](docker/README.md).

---

## 📓 What's in this repo

| Path | What it is |
| --- | --- |
| [`notebooks/01_getting_started_with_fluss.ipynb`](notebooks/01_getting_started_with_fluss.ipynb) | The guided tutorial: **A** connect → **B** push events to a log table → **C** pull into pandas/Polars/DuckDB → **D** aggregate & upsert to a primary-key table → **E** point-lookup + a push→pull→push→pull loop |
| [`examples/log_table_quickstart.py`](examples/log_table_quickstart.py) | Standalone script: append-only ingest + scan-back |
| [`examples/pk_table_quickstart.py`](examples/pk_table_quickstart.py) | Standalone script: upsert + lookup + partial update + delete |
| [`tutorials/getting-started.md`](tutorials/getting-started.md) | Prose companion to the notebook |
| [`docker/`](docker/) | The compose stack + Jupyter image |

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
