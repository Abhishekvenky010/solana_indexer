# Day 0 — the fire hose and the drain

## Run it

```bash
cargo run
```

You'll see something like:

```
INFO bucket holds 8 items, DB write costs ~200ms
INFO batch #1: writing 25 rows  (sig00000 .. sig00024)
INFO batch #2: writing 25 rows  (sig00025 .. sig00049)
INFO timer fired -> flushing partial batch
INFO batch #3: writing 1 rows  (sig00050 .. sig00050)
...
INFO producer finished: sent 300 txns
INFO consumer finished: wrote 300 rows in 14 batches, checkpoint = slot 199
```

Now do this bit of arithmetic:

- 300 transactions, one every 2ms = **600ms** of producing.
- 14 batches, 200ms each = **2,800ms** of writing.
- The program actually takes about **2.8 seconds**.

The producer *wanted* to finish in 600ms but took 2.8s. It spent 2.2 seconds
**waiting**. That waiting is backpressure: the drain (200ms per batch) is
slower than the hose (2ms per item), the bucket fills, and `send().await` parks
the producer until there's room.

Nothing was lost — all 300 rows got written. The cost was time, not data.

### See the bucket for yourself

The bucket is real; the code just doesn't print it. Add these two lines inside
`produce()`, right after the `send`:

```rust
let depth = CHANNEL_SIZE - tx.capacity();
info!("sent {i:>3}  bucket depth {depth}/{CHANNEL_SIZE}");
```

Run again. You'll see it climb to `8/8` and stay pinned there — that's the
moment the producer is blocked. Delete the lines afterwards.

## Exercises (do these in order — 45 min total)

### 1. Open up the bucket
Change `CHANNEL_SIZE` to `1`, run, then to `1000`, run again.

- At `1`: the producer is blocked almost immediately. Why?
- At `1000`: the producer never blocks. What did you pay for that? (Hint: memory,
  and a longer gap between "we received it" and "it's saved". If the process is
  killed at item 900, how much work is lost?)

**Lesson:** buffer size is a tradeoff, not a setting. Small = safe, slow. Large = fast, lossy.

### 2. Make the drain fast
Set `DB_WRITE_COST` to `Duration::from_millis(1)` and run.

The producer should never block. Now the same code handles both cases — no
rewriting. That's the point of the bucket.

### 3. Break it on purpose (this is the important one)
Change `tx.send(txn).await` to `tx.try_send(txn)`, and handle the error by
counting dropped items:

```rust
if tx.try_send(txn).is_err() {
    dropped += 1;   // bucket was full, item thrown away
}
```

Run it. **How many transactions did you silently lose?**

This is exactly what happens in a real indexer with an unbounded or
non-blocking buffer: you don't get an error, you get *missing data*, and your
indexer quietly becomes wrong. This is why the real indexer has a **DLQ** —
a place for items that couldn't be handled, so nothing disappears without a trace.

### 4. Kill it mid-batch
Add a `tokio::time::sleep(Duration::from_secs(5)).await;` at the top of a
`write_batch` so you have time, then `cargo run` and hit `Ctrl-C` during a write.

Ask yourself: the checkpoint was at the end of the last finished batch. The
5 rows in the current batch are gone. On restart, where does the indexer
resume from — and what happens to those 5 rows?

**This is the bug we talked about.** If the checkpoint is written separately
from the data, a crash either loses rows or re-processes them. The fix is to
write the checkpoint in the *same transaction* as the batch. Remember this
answer — it's a real interview question, and now you've seen it with your own eyes.

## What maps to what

| This file | The real indexer |
|---|---|
| the gRPC stream (the hose) | Solana itself — you can't slow it down |
| `produce()` (the hand holding the hose) | the Yellowstone gRPC subscription task |
| `mpsc::channel(8)` (the bucket) | the in-memory event buffer |
| `consume()` + `select!` | the ingestion pipeline loop |
| `write_batch()` | `sqlx` INSERT with `ON CONFLICT` |
| `last_slot` (the note on the wall) | the `indexer_state` row |
| exercise 3's `dropped` counter | the `dlq` table |

## Checkpoint

Before moving to day 1, you should be able to explain, out loud, in your own words:

1. Why is there a channel instead of writing to the DB directly in the producer?
2. What happens when the bucket is full?
3. Why does the consumer flush on a timer as well as on a full batch?
4. Why is dropping data silently worse than blocking?
5. Why must the checkpoint be saved together with the data?

If all five are easy, you understand the architecture. If one is fuzzy, say so
and we'll go over it before writing day 1.
