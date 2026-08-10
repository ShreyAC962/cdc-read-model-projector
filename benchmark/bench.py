"""Propagation-latency and replay benchmark.

Measures, using Postgres-stamped timestamps so process clock skew is irrelevant:
- end-to-end propagation p50/p95/p99 (source commit -> read model updated) while a
  projector runs in the background,
- sustained projection throughput (changes/sec),
- full replay-from-LSN wall time to rebuild the entire read model.
"""

from __future__ import annotations

import asyncio
import json
import pathlib
import random
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))

from cdc import writer  # noqa: E402
from cdc.config import Settings  # noqa: E402
from cdc.db import apply_schema, create_pool, reset  # noqa: E402
from cdc.projector import Projector  # noqa: E402


async def main() -> None:
    settings = Settings(_env_file=None)
    pool = await create_pool(settings)
    await apply_schema(pool)
    await reset(pool)
    proj = Projector(pool, batch=1000)

    rng = random.Random(7)
    n_orders = 2000
    stop = False

    async def project_loop():
        while not stop:
            if await proj.run_once() == 0:
                await asyncio.sleep(0.005)

    task = asyncio.create_task(project_loop())
    t0 = time.perf_counter()
    for i in range(n_orders):
        oid = f"o{i:05d}"
        await writer.create_order(pool, oid, rng.choice(["alice", "bob", "carol"]))
        for _ in range(rng.randint(1, 4)):
            await writer.add_item(pool, oid, f"SKU-{rng.randint(1,50)}", rng.randint(1, 5), rng.randint(100, 5000))  # noqa: E501
    # wait for the read model to catch up to all orders
    while True:
        async with pool.acquire() as c:
            done = await c.fetchval("SELECT count(*) FROM read_models")
        if done >= n_orders:
            break
        await asyncio.sleep(0.01)
    wall = time.perf_counter() - t0
    stop = True
    await task

    async with pool.acquire() as c:
        total_changes = await c.fetchval("SELECT count(*) FROM wal")
        lat = await c.fetchrow(
            """
            SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY d) p50,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY d) p95,
                   percentile_cont(0.99) WITHIN GROUP (ORDER BY d) p99
            FROM (
              SELECT EXTRACT(EPOCH FROM (rm.projected_at - w.committed_at)) * 1000 AS d
              FROM read_models rm
              JOIN wal w ON w.lsn = rm.src_lsn
            ) x WHERE d >= 0
            """
        )

    # replay benchmark: rebuild everything from lsn 0
    r0 = time.perf_counter()
    await proj.replay_from(0, wipe=True)
    replay_wall = time.perf_counter() - r0

    report = {
        "orders": n_orders,
        "total_changes": total_changes,
        "propagation_p50_ms": round(float(lat["p50"]), 1) if lat["p50"] is not None else None,
        "propagation_p95_ms": round(float(lat["p95"]), 1) if lat["p95"] is not None else None,
        "propagation_p99_ms": round(float(lat["p99"]), 1) if lat["p99"] is not None else None,
        "ingest_plus_project_wall_s": round(wall, 2),
        "throughput_changes_per_s": round(total_changes / wall, 1),
        "replay_rebuild_s": round(replay_wall, 2),
        "replay_changes_per_s": round(total_changes / replay_wall, 1),
    }
    pathlib.Path("benchmark/results/bench.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
