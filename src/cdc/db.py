"""Pool + schema helpers."""

from __future__ import annotations

import importlib.resources

import asyncpg

from .config import Settings


async def create_pool(settings: Settings) -> asyncpg.Pool:
    return await asyncpg.create_pool(settings.pg_dsn, min_size=2, max_size=10)


async def apply_schema(pool: asyncpg.Pool) -> None:
    sql = importlib.resources.files("cdc").joinpath("schema.sql").read_text()
    async with pool.acquire() as conn:
        await conn.execute(sql)


async def reset(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute("TRUNCATE orders, order_items, wal, read_models RESTART IDENTITY CASCADE")
        await conn.execute("UPDATE projector_checkpoint SET last_lsn = 0")
