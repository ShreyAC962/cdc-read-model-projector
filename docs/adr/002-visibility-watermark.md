# ADR-002: Advance the checkpoint by a transaction-visibility watermark, not max lsn

## Context

Change log positions (lsn) are assigned when a change is written, but transactions
commit in a different order than they write. A projector that advances its
checkpoint to the highest committed lsn it has seen will skip a lower lsn that was
still in-flight at scan time, and that change is lost forever.

## Options considered

1. Advance to max committed lsn (the naive and wrong default): the lost-update bug
   this repo reproduces in a test.
2. Wait for lsn gaps to fill before advancing: hangs forever on gaps left by
   rolled-back transactions that burned a sequence value.
3. Visibility watermark: stamp each change with its transaction id, and only apply
   changes whose xid is below the current snapshot's xmin (definitely settled),
   stopping at the first in-flight change so the checkpoint never overtakes an
   uncommitted lower lsn.

## Decision

Option 3. The snapshot xmin is exactly the boundary between "definitely committed
or aborted" and "possibly still running", so a change below it can be applied
safely and in order, and a change at or above it is deferred until its transaction
settles. Burned-sequence gaps are handled naturally: no row exists at that lsn, so
there is nothing to wait for. This is the same insight real CDC connectors encode
by reading the WAL in commit order; here it is done with txid_current() and
pg_snapshot_xmin.

## Consequences

- Positive: no lost updates under concurrent out-of-order commits (regression
  tested); no hangs on rolled-back gaps; ordering preserved per aggregate.
- Negative: the projector's visible position lags the newest write by the duration
  of the oldest in-flight transaction, so a long-running writer transaction delays
  projection of everything after it. That is the correct trade: correctness over
  freshness, and the metric to watch is oldest-in-flight-transaction age.
