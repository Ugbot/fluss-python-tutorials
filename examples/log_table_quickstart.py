#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. Distributed under the Apache License 2.0.
"""Fluss log-table quickstart: append-only ingest, then scan back.

A self-contained, runnable counterpart to section B/C of the notebook. It
generates a batch of random clickstream-style events with Faker, appends them to
an append-only (log) table using three different writer inputs (PyArrow table,
pandas DataFrame, single dict), then scans the whole log back into a pandas
DataFrame and prints a small aggregation.

Run against the compose cluster from inside the Jupyter container:

    python examples/log_table_quickstart.py

Or point it anywhere:

    FLUSS_BOOTSTRAP_SERVERS=host:port python examples/log_table_quickstart.py
"""

import asyncio
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
from faker import Faker

import fluss

DEFAULT_BOOTSTRAP_SERVERS = "coordinator-server:9123"
EVENT_TYPES = ("page_view", "add_to_cart", "checkout", "search", "logout")

# PyArrow schema for the event stream. Fluss stores this Arrow-native, so the
# same schema round-trips through writes and scans with no conversion.
EVENT_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string()),
        pa.field("user_id", pa.int32()),
        pa.field("event_type", pa.string()),
        pa.field("amount", pa.decimal128(10, 2)),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
    ]
)


def make_events(fake: Faker, n: int) -> pd.DataFrame:
    """Generate `n` random events as a pandas DataFrame (no hardcoded rows)."""
    now = datetime.now(timezone.utc)
    rows = []
    for _ in range(n):
        rows.append(
            {
                "event_id": str(uuid.uuid4()),
                "user_id": fake.random_int(min=1, max=50),
                "event_type": fake.random_element(EVENT_TYPES),
                # decimal128(10, 2): pass real Decimal objects so the pandas
                # column maps cleanly onto the Arrow decimal type.
                "amount": Decimal(f"{fake.random_int(0, 50000) / 100:.2f}"),
                "ts": fake.date_time_between(start_date="-1h", end_date=now, tzinfo=timezone.utc),
            }
        )
    return pd.DataFrame(rows)


async def main(bootstrap_servers: str | None = None) -> None:
    bootstrap_servers = bootstrap_servers or os.environ.get(
        "FLUSS_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
    )
    fake = Faker()
    Faker.seed(0)  # deterministic run-to-run, still randomized data shapes

    config = fluss.Config({"bootstrap.servers": bootstrap_servers})
    conn = await fluss.FlussConnection.create(config)
    try:
        admin = conn.get_admin()
        table_path = fluss.TablePath("fluss", "quickstart_events")

        # Rerunnable on a shared cluster.
        await admin.drop_table(table_path, ignore_if_not_exists=True)
        await admin.create_table(
            table_path,
            fluss.TableDescriptor(fluss.Schema(EVENT_SCHEMA)),
            ignore_if_exists=True,
        )
        print(f"Created log table: {table_path}")
        await _await_bucket_leader(admin, table_path)

        table_info = await admin.get_table_info(table_path)
        num_buckets = table_info.num_buckets

        # --- PUSH: three writer inputs into the same append writer ---
        table = await conn.get_table(table_path)
        writer = table.new_append().create_writer()

        # 1) A pandas DataFrame.
        df = make_events(fake, 300)
        pa_table = pa.Table.from_pandas(df, schema=EVENT_SCHEMA, preserve_index=False)
        writer.write_arrow(pa_table)

        # 2) A second batch written straight from pandas.
        writer.write_pandas(make_events(fake, 150))

        # 3) A single hand-built record (dict input).
        writer.append(
            {
                "event_id": str(uuid.uuid4()),
                "user_id": 7,
                "event_type": "checkout",
                "amount": Decimal("129.99"),
                "ts": datetime.now(timezone.utc),
            }
        )
        await writer.flush()
        total_written = pa_table.num_rows + 150 + 1
        print(f"Appended and flushed {total_written} events")

        # --- PULL: scan the whole log back into a pandas DataFrame ---
        scanner = await table.new_scan().create_record_batch_log_scanner()
        scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})
        # to_pandas()/to_arrow() are synchronous one-shot reads up to the
        # current end of the log -- not coroutines.
        scanned = scanner.to_pandas()
        assert len(scanned) == total_written, (
            f"scanned {len(scanned)} rows, expected {total_written}"
        )
        print(f"Scanned {len(scanned)} events back from the log")

        # A tiny aggregation to prove the data is real and usable.
        scanned["amount"] = scanned["amount"].astype(float)
        by_type = (
            scanned.groupby("event_type")["amount"].agg(["count", "sum"]).sort_values("count", ascending=False)
        )
        print("\nEvents by type:")
        print(by_type.to_string())

        await admin.drop_table(table_path, ignore_if_not_exists=True)
        print(f"\nDropped log table: {table_path}")
    finally:
        conn.close()  # synchronous
        print("Connection closed")


async def _await_bucket_leader(admin, table_path, *, attempts=60, delay_s=0.5):
    """A fresh table briefly reports "not leader" until bucket leaders elect."""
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


if __name__ == "__main__":
    asyncio.run(main())
