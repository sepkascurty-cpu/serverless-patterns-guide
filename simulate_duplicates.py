"""Simulate at-least-once delivery: why idempotency + partial batch matter.

Plain-words version: a queue like SQS is a courier who would rather deliver
your parcel twice than lose it. That is safe for parcels, dangerous for
payments -- "delivered twice" can mean "charged twice". This script models
three consumer designs against the same duplicate-heavy traffic and counts
what actually happens to 10,000 orders.

Designs compared:
  A. Naive            -- process every delivery, no memory.
  B. Claim-first      -- remember the order ID *before* processing, skip
                         repeats. (The original handler.py did this.)
  C. Claim + release  -- remember before processing, but if processing
                         fails, forget the claim so the retry can succeed,
                         and only mark COMPLETED after success.

Also compared: whole-batch retry vs partial batch response (how many
already-good messages get redelivered because one sibling failed).

Run:  python3 simulate_duplicates.py     (deterministic, seed fixed)
"""

import random

ORDERS = 10_000
BATCH = 10
DUPLICATE_RATE = 0.05   # 5% of deliveries are redeliveries of an earlier order
FAILURE_RATE = 0.02     # 2% of processing attempts fail transiently
SEED = 42


def deliveries(rng):
    """Yield order IDs as a queue would deliver them: each order once,
    plus random duplicates sprinkled in (at-least-once delivery)."""
    stream = list(range(ORDERS))
    dupes = [rng.randrange(ORDERS) for _ in range(int(ORDERS * DUPLICATE_RATE))]
    stream += dupes
    rng.shuffle(stream)
    return stream


def run(design, stream, rng, max_attempts=3):
    """Process deliveries; a failed message is redelivered by the queue
    (up to max_attempts, then it lands in the dead-letter queue)."""
    from collections import deque
    queue = deque((oid, 1) for oid in stream)
    charged, seen = {}, set()
    while queue:
        oid, attempt = queue.popleft()
        if design in ("B", "C") and oid in seen:
            continue      # duplicate delivery, skipped
        if design in ("B", "C"):
            seen.add(oid)  # claim BEFORE processing
        if rng.random() < FAILURE_RATE:
            if design == "C":
                seen.discard(oid)   # release claim -> retry can succeed
            if attempt < max_attempts:
                queue.append((oid, attempt + 1))  # queue redelivers
            continue
        charged[oid] = charged.get(oid, 0) + 1
    double = sum(1 for v in charged.values() if v > 1)
    return double, ORDERS - len(charged)


def batch_redeliveries(rng):
    """One poison message in a batch of 10: whole-batch retry redelivers
    the 9 good siblings too; partial batch response redelivers only 1."""
    batches = ORDERS // BATCH
    poisoned = sum(1 for _ in range(batches)
                   if any(rng.random() < FAILURE_RATE for _ in range(BATCH)))
    return poisoned, poisoned * BATCH, poisoned * 1


def main():
    rng = random.Random(SEED)
    stream = deliveries(rng)
    print(f"orders={ORDERS} deliveries={len(stream)} "
          f"duplicate_rate={DUPLICATE_RATE:.0%} failure_rate={FAILURE_RATE:.0%}")
    print(f"{'design':<22}{'double-charged':>15}{'never charged':>15}")
    for design, label in [("A", "A naive"),
                          ("B", "B claim-first"),
                          ("C", "C claim + release")]:
        double, never = run(design, stream, random.Random(SEED + 1))
        print(f"{label:<22}{double:>15}{never:>15}")
    poisoned, whole, partial = batch_redeliveries(random.Random(SEED + 2))
    print(f"\nbatches with >=1 failure: {poisoned} of {ORDERS // BATCH}")
    print(f"redeliveries, whole-batch retry : {whole}")
    print(f"redeliveries, partial batch     : {partial}")


if __name__ == "__main__":
    main()
