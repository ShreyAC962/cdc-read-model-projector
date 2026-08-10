"""The projector: consumes the change log in lsn order and (re)builds denormalized
order documents in the read-model store.

Two guarantees:

1. Ordering. Changes are applied strictly in ascending lsn. A document is rebuilt
   from the CURRENT source rows (order + its items) rather than by mutating the
   previous document, so an update and its triggering change can never be applied
   out of order relative to each other, and the document always reflects a
   consistent snapshot of the order at that lsn.

2. Exactly-once against the log. The document write and the checkpoint advance
   commit in ONE transaction. A crash re-reads from the last committed checkpoint;
   reprocessing a change is idempotent because the document is rebuilt from source,
   not incremented.

Replay-from-LSN resets the checkpoint (and optionally the read models) and lets
the same loop rebuild every document. Because rebuild is deterministic from source
state, a full replay produces byte-identical documents to the incremental run.
"""

from __future__ import annotations

import json

import asyncpg

from .logging_config import get_logger

_log = get_logger("projector")


def build_document(order_row: dict, item_rows: list[dict]) -> dict:
    """Deterministic denormalized document. Items sorted by id for stable output;
    totals computed so the read side never joins."""
    items = [
        {"sku": r["sku"], "qty": r["qty"], "price_c": r["price_c"], "line_total_c": r["qty"] * r["price_c"]}
        for r in sorted(item_rows, key=lambda r: r["id"])
    ]
    return {
        "order_id": order_row["id"],
        "customer": order_row["customer"],
        "status": order_row["status"],
        "items": items,
        "item_count": sum(i["qty"] for i in items),
        "total_c": sum(i["line_total_c"] for i in items),
    }


class Projector:
    def __init__(self, pool: asyncpg.Pool, batch: int = 500) -> None:
        self._pool = pool
        self._batch = batch

    async def _rebuild_order(self, conn, order_id: str, at_lsn: int) -> None:
        order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
        if order is None:
            await conn.execute("DELETE FROM read_models WHERE order_id=$1", order_id)
            return
        items = await conn.fetch("SELECT * FROM order_items WHERE order_id=$1", order_id)
        doc = build_document(dict(order), [dict(i) for i in items])
        await conn.execute(
            "INSERT INTO read_models (order_id, doc, src_lsn) VALUES ($1, $2::jsonb, $3) "
            "ON CONFLICT (order_id) DO UPDATE SET doc = EXCLUDED.doc, src_lsn = EXCLUDED.src_lsn",
            order_id, json.dumps(doc), at_lsn)

    async def run_once(self) -> int:
        """Apply one batch of changes past the checkpoint. Returns changes applied."""
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                cp = await conn.fetchval(
                    "SELECT last_lsn FROM projector_checkpoint WHERE id=1 FOR UPDATE")
                changes = await conn.fetch(
                    "SELECT lsn, key FROM wal WHERE lsn > $1 ORDER BY lsn LIMIT $2", cp, self._batch)
                if not changes:
                    return 0
                # Collapse to the affected orders in lsn order; rebuild each once at
                # the max lsn seen for it in this batch.
                last_for_order: dict[str, int] = {}
                for c in changes:
                    last_for_order[c["key"]] = c["lsn"]
                for order_id in last_for_order:  # dict preserves first-seen order
                    await self._rebuild_order(conn, order_id, last_for_order[order_id])
                max_lsn = changes[-1]["lsn"]
                await conn.execute("UPDATE projector_checkpoint SET last_lsn=$1 WHERE id=1", max_lsn)
                return len(changes)

    async def catch_up(self) -> int:
        total = 0
        while True:
            n = await self.run_once()
            if n == 0:
                return total
            total += n

    async def replay_from(self, lsn: int = 0, wipe: bool = True) -> int:
        """Rebuild the read model from a given lsn (default: the beginning)."""
        async with self._pool.acquire() as conn:
            if wipe:
                await conn.execute("TRUNCATE read_models")
            await conn.execute("UPDATE projector_checkpoint SET last_lsn=$1 WHERE id=1", lsn)
        _log.info("replay_start", from_lsn=lsn)
        return await self.catch_up()
