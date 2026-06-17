# Getting Started with Apache Fluss in Python

This is the prose companion to
the speedrun [`notebooks/00_quickstart_speedrun.ipynb`](../notebooks/00_quickstart_speedrun.ipynb)
and the full **Zero → Hero** series (`01`–`10`) indexed in the
[main README](../README.md#-zero--hero-learning-path).
Read it first if you want the mental model before running cells, or alongside
the notebook as a reference.

## The mental model

Apache Fluss is **streaming storage**. Think of it as the durable, queryable
layer underneath a stream processor — it keeps your event log *and* the
materialized current state, and it stores both in **Apache Arrow** columnar
format. That last detail is why Python feels so natural here: pandas, Polars,
DuckDB, and PyArrow all speak Arrow, so data crosses the boundary with no
serialization tax.

A cluster has three pieces:

- **CoordinatorServer** — metadata and cluster control. Clients bootstrap here.
- **TabletServer(s)** — store the actual data in *buckets* (for parallelism).
- **ZooKeeper** — coordination and metadata persistence.

Two table shapes cover most needs:

| Table type | Analogy | Operations | Use it for |
| --- | --- | --- | --- |
| **Log table** | Kafka topic | append, scan/poll | raw event streams |
| **Primary-key table** | a keyed table / KV store | upsert, delete, lookup, partial update | current state / materialized views |

## The `pyfluss` driver

Install with `pip install pyfluss` (it's a native binding over the Fluss Rust
client and ships prebuilt wheels). The API is **async**:

```python
import fluss
conn = await fluss.FlussConnection.create(fluss.Config({"bootstrap.servers": "host:9123"}))
admin = conn.get_admin()
```

In a Jupyter cell you can `await` at the top level. In a plain script, wrap your
entry point in `asyncio.run(main())` (see the `examples/` scripts).

Schemas are ordinary **PyArrow schemas** wrapped in `fluss.Schema`; add
`primary_keys=[...]` to make a PK table.

## The five sections of the speedrun notebook

The speedrun walks a **push → pull → push → pull** story (the numbered series
then unpacks each idea in depth):

- **A · Connect.** Build a `Config`, open a `FlussConnection`, get an `admin`
  handle. The address comes from `FLUSS_BOOTSTRAP_SERVERS` (the compose stack
  sets it to `coordinator-server:9123`).
- **B · Push #1.** Define an event schema, create a log table, and append
  Faker-generated events three ways — a pandas DataFrame, a PyArrow table, and a
  single dict — then `flush()`.
- **C · Pull #1.** Scan the log back into an Arrow table and view it through
  pandas, Polars, and DuckDB. Show column projection.
- **D · Push #2.** Aggregate the log (per-user counts and totals) and `upsert`
  the results into a primary-key table. Demonstrate a partial-column update.
- **E · Pull #2 + loop.** Point-`lookup` a user's state, then run a small loop
  that pushes new events, pulls the log, pushes a recomputed rollup, and pulls a
  profile — the shape of a real ingest-and-materialize job. Finish with a delete
  and cleanup.

## Running it

The easiest path is the bundled stack — see the
[repo quickstart](../README.md#-quickstart--the-whole-thing-in-one-command) and
[`docker/README.md`](../docker/README.md). Bring it up, open
<http://localhost:8888>, and run the notebook top to bottom.

To run the standalone scripts inside the Jupyter container (or any environment
that can reach the cluster):

```bash
python examples/log_table_quickstart.py
python examples/pk_table_quickstart.py
```

Both default to `coordinator-server:9123` and honor `FLUSS_BOOTSTRAP_SERVERS`.

## Common gotchas

- **"not leader or follower" right after `create_table`.** Bucket leaders take a
  moment to elect. Poll `admin.list_offsets(...)` until it succeeds — the
  notebook's `await_bucket_leader` helper does exactly this.
- **Connecting from the host instead of the Jupyter container.** Fluss advertises
  one listener address; the stack advertises docker service hostnames so the
  in-network notebook can connect. To drive it from your laptop directly, change
  `advertised.listeners` to `localhost` (see
  [`docker/README.md`](../docker/README.md)).
- **Decimal columns.** Pass Python `Decimal` objects (not strings/floats) for
  `decimal128` fields so they map cleanly onto the Arrow type.

## Where to go next

- [Partitioned tables](https://clients.fluss.apache.org/user-guide/python/example/partitioned-tables/)
- [Continuous polling](https://clients.fluss.apache.org/user-guide/python/example/log-tables/) with `poll_arrow`
- [Flink + Fluss](https://fluss.apache.org/docs/quickstart/flink/) for cross-engine pipelines
