"""Source-side write API. In production these are the application's normal writes
to Postgres; the triggers turn them into the change stream automatically."""

from __future__ import annotations

import asyncpg


async def create_order(pool: asyncpg.Pool, order_id: str, customer: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO orders (id, customer) VALUES ($1, $2)", order_id, customer)


async def add_item(pool: asyncpg.Pool, order_id: str, sku: str, qty: int, price_c: int) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO order_items (order_id, sku, qty, price_c) VALUES ($1,$2,$3,$4)",
            order_id, sku, qty, price_c)


async def set_status(pool: asyncpg.Pool, order_id: str, status: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute("UPDATE orders SET status=$1, updated_at=now() WHERE id=$2", status, order_id)
