#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. Distributed under the Apache License 2.0.
"""Fluss primary-key-table quickstart: upsert, lookup, partial update, delete.

A self-contained, runnable counterpart to section D of the notebook. It builds a
random set of user profiles with Faker, upserts them into a primary-key table
keyed on `user_id`, then exercises point lookups, a partial column update, and a
delete -- verifying each step with an assertion.

    python examples/pk_table_quickstart.py
    FLUSS_BOOTSTRAP_SERVERS=host:port python examples/pk_table_quickstart.py
"""

import asyncio
import os
import uuid
from decimal import Decimal

import pyarrow as pa
from faker import Faker

import fluss

DEFAULT_BOOTSTRAP_SERVERS = "coordinator-server:9123"
NUM_USERS = 25

USER_SCHEMA_FIELDS = [
    pa.field("user_id", pa.int32()),
    pa.field("name", pa.string()),
    pa.field("email", pa.string()),
    pa.field("tier", pa.string()),
    pa.field("balance", pa.decimal128(10, 2)),
]


def make_users(fake: Faker, n: int) -> list[dict]:
    """Generate `n` unique-keyed user rows (no hardcoded rows)."""
    tiers = ("free", "pro", "enterprise")
    return [
        {
            "user_id": uid,
            "name": fake.name(),
            "email": f"{uuid.uuid4().hex[:8]}@{fake.free_email_domain()}",
            "tier": fake.random_element(tiers),
            "balance": Decimal(f"{fake.random_int(0, 100000) / 100:.2f}"),
        }
        for uid in range(1, n + 1)
    ]


async def main(bootstrap_servers: str | None = None) -> None:
    bootstrap_servers = bootstrap_servers or os.environ.get(
        "FLUSS_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
    )
    fake = Faker()
    Faker.seed(0)

    config = fluss.Config({"bootstrap.servers": bootstrap_servers})
    conn = await fluss.FlussConnection.create(config)
    try:
        admin = conn.get_admin()
        table_path = fluss.TablePath("fluss", "quickstart_users")

        schema = fluss.Schema(pa.schema(USER_SCHEMA_FIELDS), primary_keys=["user_id"])
        await admin.drop_table(table_path, ignore_if_not_exists=True)
        await admin.create_table(
            table_path,
            fluss.TableDescriptor(schema, bucket_count=3),
            ignore_if_exists=True,
        )
        print(f"Created PK table: {table_path}")

        table = await conn.get_table(table_path)
        assert table.has_primary_key()

        # --- PUSH: upsert the generated users ---
        users = make_users(fake, NUM_USERS)
        writer = table.new_upsert().create_writer()
        for row in users:
            writer.upsert(row)
        await writer.flush()
        print(f"Upserted {len(users)} users")

        # --- PULL: point lookups ---
        lookuper = table.new_lookup().create_lookuper()
        hit = await lookuper.lookup({"user_id": 1})
        assert hit is not None and hit["name"] == users[0]["name"]
        print(f"Lookup user_id=1 -> name={hit['name']}, tier={hit['tier']}")

        miss = await lookuper.lookup({"user_id": 999_999})
        assert miss is None
        print("Lookup user_id=999999 -> not found (expected)")

        # --- PUSH: partial update (only the balance column) ---
        partial = table.new_upsert().partial_update_by_name(["user_id", "balance"]).create_writer()
        await partial.upsert({"user_id": 1, "balance": Decimal("9999.99")}).wait()
        after = await lookuper.lookup({"user_id": 1})
        assert after["balance"] == Decimal("9999.99"), after["balance"]
        assert after["name"] == users[0]["name"], "name must be untouched"
        print(f"Partial update user_id=1 -> balance={after['balance']} (name unchanged)")

        # --- PUSH: delete ---
        await writer.delete({"user_id": 2}).wait()
        assert await lookuper.lookup({"user_id": 2}) is None
        print("Deleted user_id=2 -> confirmed absent")

        await admin.drop_table(table_path, ignore_if_not_exists=True)
        print(f"\nDropped PK table: {table_path}")
    finally:
        conn.close()  # synchronous
        print("Connection closed")


if __name__ == "__main__":
    asyncio.run(main())
