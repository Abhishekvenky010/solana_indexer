# Day 3 — the data stays

Until today, Ctrl-C lost everything. Now the data is in Postgres, the checkpoint
is real, and a restart resumes instead of starting over.

**Result:** a live run wrote 48 transfers to Neon, and a re-run against the same
slots inserted **0 new rows, 1 duplicate** — the replay bounced off
`on conflict do nothing` exactly as designed.

## Two files changed, one added

```
src/store.rs     NEW. The only file that knows SQL exists.
src/main.rs      connect once, pass the pool to the consumer
```

`domain.rs` still imports nothing. `decoder.rs` still imports only `domain`.
The SQL lives at the edge, where it belongs.

## The three things that make this correct

### 1. Idempotent writes

```sql
insert into token_transfers (...) values (...), (...)
on conflict (signature, ix_index) do nothing
```

`(signature, ix_index)` is the **idempotency key**. A transaction can contain
several transfers, so the signature alone is not unique — that's why `ix_index`
exists in the domain type.

With this key, inserting the same batch twice is safe. That is what turns
at-least-once delivery into **effectively-once effects**, and it's the honest
answer when someone asks "do you have exactly-once?" (You don't. Nobody does.
You have idempotency, which is better than a promise you can't keep.)

### 2. One transaction, two statements

```rust
let mut tx = pool.begin().await?;
// insert the rows
// update the checkpoint
tx.commit().await?;
```

The checkpoint is a **claim about what is durable**. If it commits separately:

| Crash point | Result |
|---|---|
| rows written, checkpoint not | replay, safe only because of #1 |
| checkpoint written, rows not | **permanent silent hole** |

Same commit means both or neither. That's the whole argument, and it's the
difference between a demo and something you'd run for a month.

### 3. Resume from the checkpoint

```rust
let checkpoint = store::load_checkpoint(&pool).await?;   // last_slot
// ...
from_slot: (from_slot > 0).then_some(from_slot.saturating_sub(1))
```

We resume **one slot early** on purpose:

- Re-reading a slot is free — duplicates are absorbed by `on conflict`.
- Missing one is not — it's a gap you'd have to backfill.

Asymmetry of consequences decides the tradeoff. Prefer the cheap mistake.

`load_checkpoint` and `save_batch` are two different functions for a reason:
reading at startup is a plain query, writing is a multi-statement transaction.

## One multi-row INSERT, not N INSERTs

```rust
qb.push_values(batch, |mut b, t| { ... });
```

100 rows in **one** network round trip. Over Neon, one INSERT is ~10–40ms of
pure latency, so 100 separate inserts would be 1–4 seconds per batch and you'd
never keep up with the chain.

This is the single biggest performance change of the whole project, and it's
five lines inside `store.rs`.

## Numeric, not bigint

```sql
amount numeric(30,0) not null
```

`u64` maxes out at ~1.8×10¹⁹. `bigint` is signed and stops at ~9.2×10¹⁸.
A token with 18 decimals and a large supply genuinely exceeds `bigint`, and the
insert would fail — at 3am, on one token, weeks after launch.

`numeric(30,0)` is exact, unbounded enough, and keeps integer semantics.

## Failure policy

```rust
total_written += flush(pool.as_ref(), &mut batch, last_slot).await?;
```

The `?` is a policy choice, not an accident:

> If Postgres keeps failing, **stop** with a non-zero exit. systemd restarts us,
> and the checkpoint means nothing is lost.

The alternative — log the error and drop the batch — is worse. It buys uptime
by silently producing a database that is missing rows and *looks* fine.

Day 6 adds bounded retry with backoff before giving up. Giving up is still the
last resort, not swallowing.

## Live output

```
INFO resuming from slot 524620231
INFO batch: 1 transfers -> 0 new, 1 duplicate, slot 524620230
INFO batch: 8 transfers -> 7 new, 1 duplicate, slot 524620236
INFO consumer finished: 300 txns in, 48 transfers decoded, 48 rows written, checkpoint = slot 524620231
```

Read the second line carefully. We re-read slot 524620230 because we resume one
slot early, and the database refused the duplicate. **That is the design working
in production, not in a diagram.**

## Verify it yourself

```bash
psql "$DATABASE_URL_DIRECT" -c "select count(*) from token_transfers;"
psql "$DATABASE_URL_DIRECT" -c "select signature, ix_index, mint, amount, decimals
                                from token_transfers order by slot desc limit 5;"
psql "$DATABASE_URL_DIRECT" -c "select * from indexer_state;"
psql "$DATABASE_URL_DIRECT" -c "select slot, signature from token_transfers
                                order by slot desc limit 1;"
```

Then run the indexer twice and watch the duplicate count on the second run.
That's the demonstration that matters.

## Exercises

### 1. Break idempotency on purpose
Drop the primary key constraint, run twice, and count the duplicate rows. Then
add it back. You'll never forget what it's for.

### 2. Move the checkpoint out of the transaction
Commit the rows, then update `indexer_state` in a separate statement. Add a
`std::process::abort()` between them. Restart and explain the hole you just
created.

(This is the bug from day 0, made real. Write it down for your README — it's the
best story in the project.)

### 3. Measure your write rate
```bash
psql "$DATABASE_URL_DIRECT" -c "select count(*) / 60.0 as per_sec from token_transfers;"
```
Compare against your producer's tx/s. Which is the bottleneck now?

### 4. Kill the database mid-run
Stop Neon's compute (or block your network) during a run. What happens, what
does the log say, and what does the next start do?

## Checkpoint

1. Why `(signature, ix_index)` and not just `signature`?
2. Why does the checkpoint share a transaction with the rows?
3. Why resume one slot early?
4. Why is stopping better than dropping a batch?
5. Why is one multi-row INSERT not just a micro-optimisation?
6. Why `numeric(30,0)`?

## Where we are

A pipeline that ingests, decodes, persists, and can be restarted without gaps or
duplicates. That is a genuinely useful indexer already.

Missing: metrics (how do you know it's healthy?), a way to query it, and
something to look at. Days 5–6.
