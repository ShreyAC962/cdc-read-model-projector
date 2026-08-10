# ADR-001: Rebuild documents from source state, do not mutate the previous document

## Context

A change event ("item added to order o1") could be applied by mutating the
existing read-model document (append the item, add to the total) or by rebuilding
the whole document from the current source rows for that order.

## Options considered

1. Incremental mutation: apply each change as a delta to the document. Fast, but
   every event type needs its own apply-and-undo logic, out-of-order or duplicate
   delivery corrupts the total, and a replay must reproduce the exact event order.
2. Rebuild from source: on any change to order o1, re-read o1 and its items and
   rebuild the document deterministically.

## Decision

Option 2. It makes projection idempotent for free: reprocessing a change (after a
crash, or during replay) recomputes the same document, so the checkpoint only has
to be at-least-once, not exactly-once, and duplicate or reordered delivery cannot
corrupt a total. It is also what makes replay-from-LSN byte-identical: the
document is a pure function of source state at an lsn, not of the event history
that led there. The cost is re-reading an order's rows per change, which at the
order sizes read models target is a bounded, indexed lookup.

## Consequences

- Positive: idempotent, replay-safe, one code path per entity instead of per event
  type; the byte-identical replay guarantee falls out directly.
- Negative: a change touching one field still re-reads the whole aggregate; for
  very large aggregates this is wasteful, and the documented mitigation is to
  scope aggregates small (an order, not a customer's entire history).
