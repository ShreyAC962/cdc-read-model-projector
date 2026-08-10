"""Consistency oracle: the read model must equal what a fresh projection of the
current source state would produce, document for document."""

from __future__ import annotations

import asyncpg

from .projector import build_document


async def expected_documents(pool: asyncpg.Pool) -> dict[str, dict]:
    async with pool.acquire() as conn:
        orders = await conn.fetch("SELECT * FROM orders")
        out = {}
        for o in orders:
            items = await conn.fetch("SELECT * FROM order_items WHERE order_id=$1", o["id"])
            out[o["id"]] = build_document(dict(o), [dict(i) for i in items])
    return out


async def actual_documents(pool: asyncpg.Pool) -> dict[str, dict]:
    import json
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT order_id, doc FROM read_models")
    return {r["order_id"]: (r["doc"] if isinstance(r["doc"], dict) else json.loads(r["doc"])) for r in rows}


async def divergences(pool: asyncpg.Pool) -> list[str]:
    exp = await expected_documents(pool)
    act = await actual_documents(pool)
    bad = []
    for oid, doc in exp.items():
        if act.get(oid) != doc:
            bad.append(oid)
    for oid in act:
        if oid not in exp:
            bad.append(oid)
    return sorted(set(bad))
