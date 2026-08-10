import json

import pytest

from cdc import writer
from cdc.projector import Projector, build_document
from cdc.verify import divergences


def test_build_document_is_deterministic():
    order = {"id": "o1", "customer": "a", "status": "open"}
    items = [{"id": 2, "sku": "B", "qty": 1, "price_c": 200},
             {"id": 1, "sku": "A", "qty": 2, "price_c": 100}]
    doc = build_document(order, items)
    assert [i["sku"] for i in doc["items"]] == ["A", "B"]  # sorted by id, stable
    assert doc["total_c"] == 400 and doc["item_count"] == 3


@pytest.mark.asyncio
async def test_projects_denormalized_document(pool):
    await writer.create_order(pool, "o1", "alice")
    await writer.add_item(pool, "o1", "SKU-1", 2, 500)
    await writer.set_status(pool, "o1", "paid")
    await Projector(pool).catch_up()
    async with pool.acquire() as c:
        doc = await c.fetchval("SELECT doc FROM read_models WHERE order_id='o1'")
    d = doc if isinstance(doc, dict) else json.loads(doc)
    assert d["status"] == "paid" and d["total_c"] == 1000
    assert await divergences(pool) == []


@pytest.mark.asyncio
async def test_delete_removes_document(pool):
    await writer.create_order(pool, "o1", "alice")
    proj = Projector(pool)
    await proj.catch_up()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM orders WHERE id='o1'")
    await proj.catch_up()
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM read_models WHERE order_id='o1'") == 0


@pytest.mark.asyncio
async def test_checkpoint_makes_reprocessing_idempotent(pool):
    await writer.create_order(pool, "o1", "alice")
    await writer.add_item(pool, "o1", "SKU-1", 1, 100)
    proj = Projector(pool)
    assert await proj.catch_up() > 0
    assert await proj.catch_up() == 0  # nothing new past the checkpoint
    assert await divergences(pool) == []
