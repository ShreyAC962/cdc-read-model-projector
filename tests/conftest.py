import pytest_asyncio

from cdc.config import Settings
from cdc.db import apply_schema, create_pool, reset


@pytest_asyncio.fixture
async def pool():
    p = await create_pool(Settings(_env_file=None))
    await apply_schema(p)
    await reset(p)
    yield p
    await p.close()
