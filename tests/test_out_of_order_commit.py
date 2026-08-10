import asyncpg
import pytest

from cdc import writer
from cdc.config import Settings
from cdc.projector import Projector
from cdc.verify import divergences


@pytest.mark.asyncio
async def test_out_of_order_commit_does_not_lose_updates(pool):
    """War-story regression: a transaction whose wal lsn is LOWER but which commits
    LATER than a higher-lsn transaction must not be skipped by the projector."""
    dsn = Settings(_env_file=None).pg_dsn
    await writer.create_order(pool, "o1", "alice")
    proj = Projector(pool)
    await proj.catch_up()

    a = await asyncpg.connect(dsn)
    b = await asyncpg.connect(dsn)
    ta = a.transaction(); await ta.start()
    await a.execute("INSERT INTO order_items (order_id, sku, qty, price_c) VALUES ('o1','SKU-A',1,100)")
    tb = b.transaction(); await tb.start()
    await b.execute("INSERT INTO order_items (order_id, sku, qty, price_c) VALUES ('o1','SKU-B',1,200)")
    await tb.commit()               # higher lsn commits first
    await proj.catch_up()           # projector must NOT advance past the still-open lower lsn
    await ta.commit()               # lower lsn commits after
    await proj.catch_up()
    await a.close(); await b.close()

    assert await divergences(pool) == []
