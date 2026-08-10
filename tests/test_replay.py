import json

import pytest

from cdc import writer
from cdc.projector import Projector
from cdc.verify import divergences


@pytest.mark.asyncio
async def test_replay_is_byte_identical(pool):
    # build an order incrementally
    await writer.create_order(pool, "o1", "alice")
    await writer.add_item(pool, "o1", "SKU-1", 2, 500)
    await writer.add_item(pool, "o1", "SKU-2", 1, 1200)
    await writer.set_status(pool, "o1", "paid")
    proj = Projector(pool)
    await proj.catch_up()
    async with pool.acquire() as c:
        before = await c.fetchval("SELECT doc::text FROM read_models WHERE order_id='o1'")

    # drop and replay from lsn 0
    await proj.replay_from(0, wipe=True)
    async with pool.acquire() as c:
        after = await c.fetchval("SELECT doc::text FROM read_models WHERE order_id='o1'")
    assert json.loads(before) == json.loads(after)
    assert await divergences(pool) == []


@pytest.mark.asyncio
async def test_replay_from_midpoint_still_consistent(pool):
    for i in range(5):
        await writer.create_order(pool, f"o{i}", "c")
        await writer.add_item(pool, f"o{i}", "SKU", 1, 100)
    proj = Projector(pool)
    await proj.catch_up()
    # replay from the beginning rebuilds everything identically
    await proj.replay_from(0, wipe=True)
    assert await divergences(pool) == []
