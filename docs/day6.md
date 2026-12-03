# Day 6 — making it observable, and honest about failure

Days 1–5 built something that works when everything goes right. Today is about
the other case: how do you know it is still working, and what happens when the
database says no?

Three pieces:

1. **`/metrics`** — counters and gauges in the format Prometheus scrapes.
2. **A heartbeat** — the one number that tells "quiet chain" from "stuck process".
3. **Retry + DLQ** — a bounded number of retries, then the batch goes to disk
   instead of vanishing or killing the process.

**Result:** the indexer exposes `http://127.0.0.1:9091/metrics`; a forced
database failure writes the batch to `dlq/*.jsonl`, advances the checkpoint, and
keeps running; `cargo run --bin replay_dlq` puts those rows back.

---

## 1. Why a separate `/metrics` listener inside the indexer

The counters live in **this process's memory** (`AtomicU64`). The API is a
different process, and two processes cannot share an `AtomicU64`. Shipping the
numbers over the network to the API would add a hop and a failure mode for no
benefit.

So the indexer listens on its own port:

```rust
// src/main.rs
let metrics_addr = std::env::var("METRICS_ADDR").unwrap_or_else(|_| "127.0.0.1:9091".to_string());
tokio::spawn(async move {
    if let Err(e) = serve_metrics(&metrics_addr).await {
        warn!("metrics server stopped: {e}");
    }
});
```

Two details that matter:

- It is **spawned, not awaited**. If the metrics port is taken, the indexer still
  indexes. Observability failing must not take down the thing it observes.
- It is bound to `127.0.0.1`. A Prometheus server on another machine would need a
  reverse proxy and auth; not today.

```bash
curl -s localhost:9091/metrics | grep -v '^#'
```

```
indexer_transactions_received_total 300
indexer_transfers_decoded_total 15
indexer_rows_written_total 3
indexer_rows_duplicate_total 1
indexer_batches_flushed_total 1
indexer_db_errors_total 0
indexer_slot_regressions_total 0
indexer_slot_distance_total 0
indexer_resume_fallbacks_total 0
indexer_dlq_written_total 0
indexer_channel_depth 51
indexer_checkpoint_slot 529032544
indexer_heartbeat_timestamp_seconds 1796303643
```

## 2. Counter vs gauge — the only rule that matters

A **counter** only goes up. A **gauge** is a value right now.

Prometheus computes `rate()` from counters by subtracting consecutive samples.
If a "counter" ever decreases, `rate()` goes negative and the graph lies in a way
nobody notices for weeks. So:

| Metric | Type | Why |
|---|---|---|
| `transactions_received_total` | counter | only ever increases |
| `rows_written_total` | counter | only ever increases |
| `channel_depth` | gauge | rises and falls with load |
| `checkpoint_slot` | gauge | is a position, not a total |
| `heartbeat_timestamp_seconds` | gauge | a timestamp, replaced each tick |

The `_total` suffix is the Prometheus convention for counters. `indexer_` is the
namespace so this does not collide with process or Postgres metrics.

### Why `Relaxed` atomics

Every counter is an `AtomicU64` loaded with `Ordering::Relaxed`. That ordering
does not guarantee other threads see updates in a particular order — but each
counter only needs to be *eventually* visible to the metrics task, and nothing
else. `SeqCst` would put a memory fence on every message for no benefit.

```rust
pub fn inc(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}
```

### Why hand-rolled instead of the `prometheus` crate

The exposition format is four lines of text per metric, and the storage is an
`AtomicU64`. A dependency would hide the two things worth understanding: what a
counter is, and what a scraper does with it. The whole file is ~200 lines with
comments.

## 3. The heartbeat fixes the day-4 `/health` blind spot

Day 4's `/health` reported `staleness_seconds` from the last written row. That is
wrong in one specific and dangerous way:

> A quiet chain and a wedged indexer both stop writing rows.

The API cannot tell them apart. The fix is a metric that ticks on a **timer**,
not on data:

```rust
_ = ticker.tick() => {
    metrics::beat();               // set heartbeat to now
    if !batch.is_empty() {
        flush(...).await?;
    }
}
```

Now alert on:

```
time() - indexer_heartbeat_timestamp_seconds > 15
```

A stale heartbeat means the loop is not running. A fresh heartbeat with a flat
`checkpoint_slot` means the loop is running but the chain is quiet. Those are
different pages.

## 4. Slot gaps — and why a filtered stream lies

Naively, "gap detection" is:

```rust
if txn.slot > last_slot + 1 { /* gap! */ }
```

But our subscription is filtered:

```rust
account_include: vec![decoder::SPL_TOKEN, decoder::TOKEN_2022]
```

Slots with no token activity produce **no update at all**. A distance of 40
between two updates is normal on a quiet devnet. So the code counts two
different things:

```rust
if last_slot > 0 {
    if txn.slot < last_slot {
        metrics::inc(&metrics::SLOT_REGRESSIONS);   // real anomaly
        warn!("slot went backwards: {} -> {}", last_slot, txn.slot);
    } else if txn.slot > last_slot + 1 {
        metrics::add(&metrics::SLOT_DISTANCE, txn.slot - last_slot - 1); // usually quiet
    }
}
```

- **Regression** (`slot` goes backwards): a reorg, a duplicate, or a provider
  bug. Counted, logged, not corrected. Automatic rollback is future work.
- **Distance** (`slot` jumps forward): *usually* just a quiet slot on a filtered
  stream. It is a distance, not a proven gap.

Real gap detection needs an unfiltered source or an RPC comparison. Pretending
otherwise would be the exact kind of dashboard that looks green while missing
data.

### The one gap we *can* prove

There is a case where a hole is certain: the checkpoint is older than the
provider's retention window, so the replay cannot happen at all. We found this
by accident during today's run:

```
Error: code: 'Operation was attempted past the valid range',
message: "Requested slot 524620271 is older than the oldest available slot 528168077."
```

That is a **crash loop waiting to happen**: the checkpoint never moves, so every
restart repeats the same failure. The fix is to fall back to the live tip —
loudly, with a counter:

```rust
Err(e) if from.is_some() && is_slot_too_old(&e) => {
    warn_resume_fallback(from.unwrap());
    from = None;          // next subscribe starts at the tip
    continue;
}
```

`indexer_resume_fallbacks_total` is therefore the honest gap number: **every
increment is a range we never indexed** and must backfill.

## 5. The bug that taught the most: the error is not where you think

The first attempt only handled the error at **subscribe** time:

```rust
let (_sink, mut stream) = match client.subscribe_with_request(...).await {
    Err(e) if is_slot_too_old(&e) => { /* fall back */ }
    ...
};
```

It compiled, and it did not work. The log said:

```
INFO replaying from slot 524620271
Error: ... Requested slot 524620271 is older than the oldest available slot ...
```

The subscribe **succeeded**; the error arrived on the **first stream poll**:

```rust
while let Some(message) = stream.next().await {
    let Some(UpdateOneof::Transaction(update)) = message?.update_oneof else { ... };
    //                                                  ^ this `?` propagated it
}
```

So the reconnect logic has to wrap *both* the subscribe and the first poll. That
is why the loop now looks like this:

```rust
loop {
    let (sink, mut stream) = subscribe(from).await?;   // handles error at subscribe
    let mut reconnect = false;

    while let Some(message) = stream.next().await {
        let message = match message {
            Ok(m) => m,
            Err(e) if from.is_some() && is_slot_too_old(&e) => {
                warn_resume_fallback(from.unwrap());
                from = None;
                reconnect = true;
                break;                                  // handles error at poll
            }
            Err(e) => return Err(e).context("stream error"),
        };
        ...
    }

    drop(sink);
    if !reconnect { break; }
}
```

The lesson: **an API returning `Ok` does not mean the operation succeeded.** For
streaming APIs, success is "the first item arrived", not "the call returned".

## 6. Retry with backoff — safe only because the write is idempotent

```rust
const MAX_ATTEMPTS: u32 = 3;

async fn save_with_retry(...) -> Result<u64> {
    let mut backoff = Duration::from_millis(200);
    loop {
        match store::save_batch(pool, batch, last_slot).await {
            Ok(n) => return Ok(n),
            Err(e) => {
                metrics::inc(&metrics::DB_ERRORS);
                if attempt >= MAX_ATTEMPTS { return Err(e)...; }
                sleep(backoff).await;
                backoff *= 2;     // 200ms, then 400ms
            }
        }
    }
}
```

Three attempts, 200ms then 400ms. Enough for a dropped connection or a Neon
compute waking up; not enough to hide a broken database behind a growing queue
of stuck batches.

**Why retrying is safe:** the INSERT is
`on conflict (signature, ix_index) do nothing`. The transaction that timed out
may have committed. The retry then inserts 0 rows and reports them as
duplicates — the right answer either way. This is the payoff of day 3's
idempotency key, and it is why a retry here is not a data-corruption bug.

## 7. DLQ — the batch goes to disk, not to /dev/null

When all retries fail, there are three bad options and one good one:

| Option | Problem |
|---|---|
| Drop the batch, keep going | Silent data loss. Worst. |
| Stop the process | Safe, but a single poison row becomes an outage. |
| Retry forever | The queue grows without bound; memory dies. |
| **Write to disk, keep going** | Rows are durable somewhere. This is the DLQ. |

The dead-letter file is JSON Lines — one self-contained object per row, so a
partial write is still parseable line by line:

```json
{"amount":"2000000","authority":"4tvns…","decimals":null,"from":"8Anq…","ix_index":4,"mint":null,"program":"spl-token","signature":"3HRW…","slot":529032470,"to":"G2YJ…"}
```

`amount` is a **string**, for the same reason it is a string in the API: a `u64`
above 2^53 loses precision the moment any JavaScript tool touches it.

### Checkpoint semantics (the subtle part)

The checkpoint means "everything up to here is durably captured". A DLQ file *is*
durable capture, just not in Postgres. So the order is:

1. Write the DLQ file.
2. `set_checkpoint(last_slot)`.
3. Increment `indexer_dlq_written_total`, clear the batch, continue.

If step 2 fails, the database is genuinely unreachable: **stop**, leaving the
DLQ file and the old checkpoint behind. On restart, either the chain re-delivers
those slots (idempotent) or the replay tool inserts them. Nothing is lost.

The trade-off is explicit and documented: after a DLQ write, the table and the
checkpoint disagree until replay runs. `indexer_dlq_written_total > 0` is an
alert, not a "handled" event.

### Rehearsing the failure: `FORCE_DLQ=1`

The DLQ path is code you can never reach on purpose, so it rots. A fault
injection flag makes it reachable:

```rust
fn force_dlq() -> bool {
    std::env::var("FORCE_DLQ").is_ok_and(|v| v == "1")
}
```

```bash
FORCE_DLQ=1 MAX_TXNS=400 cargo run --bin solana-indexer
```

Observed:

```
WARN  batch write failed (attempt 1/3): FORCE_DLQ=1: injected database failure
WARN  batch write failed (attempt 2/3): FORCE_DLQ=1: injected database failure
ERROR database refused 18 rows at slot 529032529 after retries; preserved them in dlq/…jsonl
INFO  consumer finished: 400 txns in, 24 transfers decoded, 0 rows written
```

The timestamps in the log are 200ms apart, then 400ms — the backoff, visible.

### Replay

```bash
cargo run --bin replay_dlq
```

```
INFO replay_dlq: replayed dlq/batch-529032471-….jsonl
INFO replay_dlq: replayed dlq/batch-529032529-….jsonl
INFO replay_dlq: replayed dlq/batch-529032538-….jsonl
INFO replay_dlq: 3 file(s): 24 rows read, 12 new, 12 already present
```

Why 12 duplicates? Because replay is idempotent and a normal run had already
written some of those slots. `on conflict do nothing` turns that into 12 skips
instead of 12 errors. That is the design working, not a bug.

After a file is replayed it is moved to `dlq/replayed/` — the move is the
acknowledgement. If the process dies mid-replay, the file stays and the next run
retries it; a partial replay is harmless because it is idempotent.

`replay_dlq` deliberately **does not touch the checkpoint**. Replaying an old
batch must never drag the live indexer backwards.

## 8. What the metrics showed during a real run

```
indexer_transactions_received_total 300     # producer kept up
indexer_transfers_decoded_total 15          # ~1 transfer per 20 txns
indexer_rows_written_total 3
indexer_rows_duplicate_total 1              # resume overlap, skipped correctly
indexer_batches_flushed_total 1
indexer_db_errors_total 0
indexer_channel_depth 51                    # consumer behind producer: backpressure
indexer_checkpoint_slot 529032544
indexer_heartbeat_timestamp_seconds …       # 3s old at scrape time
```

`channel_depth = 51` with a 1024-slot channel is exactly what backpressure is
supposed to look like: the producer is faster than the writer, the buffer fills,
and `send().await` starts to wait. A depth that never moves would be suspicious.

## 9. Honest limitations (day 6)

- **No Prometheus server in the repo.** The endpoint is scrape-ready; nothing
  scrapes it. Wiring a `prometheus.yml` and Grafana is a separate exercise.
- **Gap detection is partial.** Distance is not a gap; only the resume-fallback
  counter proves a hole.
- **The DLQ is local disk.** If the container dies, the file dies with it. A real
  system would use S3 or a Postgres table that is still writable when the main
  table is not.
- **Replay is manual.** There is no background worker watching `dlq/`.
- **`FORCE_DLQ` must never be set in production.** It is a rehearsal switch.
- **No reorg rollback.** Regressions are counted, not corrected.
- **Retries are per-batch, not per-row.** One poison row sends the whole batch to
  the DLQ. Splitting the batch on failure is the next refinement.

## 10. The interview sentences

> "The metrics listener is a separate tokio task bound to localhost, spawned
> rather than awaited, so observability failing cannot take down ingestion.
> Counters are `Relaxed` atomics and only ever increase, because `rate()` depends
> on monotonicity."

> "The heartbeat is a gauge written on a timer, not on data, so a quiet chain and
> a wedged process look different. Alert on heartbeat staleness, not on row
> counts."

> "Retries are only safe because the write is idempotent on
> `(signature, ix_index)`. After three attempts the batch goes to a JSONL
> dead-letter file, the checkpoint advances because the bytes are durable, and a
> replay tool with the same idempotency guarantee puts them back. A metric makes
> the gap visible instead of silent."

> "The slot-too-old error arrived on the first stream poll, not at subscribe — the
> subscribe returned `Ok`. So the reconnect logic wraps both. An `Ok` from a
> streaming call only means the call returned, not that the stream is usable."
