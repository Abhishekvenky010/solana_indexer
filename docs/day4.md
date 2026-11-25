# Day 4 — a second process

The indexer was write-only. Today it got a mouth: a read-only HTTP API over the
same tables, running as its **own binary**.

**Result:** four endpoints, live against Neon.

```
$ curl -s localhost:8080/health
{"ok":true,"last_slot":524620272,"staleness_seconds":364786.3,"uptime_seconds":7}

$ curl -s localhost:8080/stats
{"rows":70,"signatures":56,"mints":5,"min_slot":524620185,"max_slot":524620272,
 "last_hour":0,"checkpoint":524620272}

$ curl -s 'localhost:8080/transfers?limit=2'
[{"signature":"245Ywgd…","ix_index":3,"slot":524620272,"amount":"20000000",…},
 {"signature":"2qnbea…","ix_index":0,"slot":524620264,"amount":"100000000",…}]

$ curl -s localhost:8080/transfers/notarealsignature -w ' [%{http_code}]'
{"error":"no transfers for that signature"} [404]
```

## The structural change: `lib.rs`

A Rust **binary is a sealed box.** `src/main.rs` was the crate root, so its
`mod domain;` existed *inside* that box. A second binary cannot import it —
`src/bin/api.rs` is its own crate root, and `crate::domain` there means "domain
inside the api binary", which is empty.

So the shared half moved to `src/lib.rs`:

```
src/lib.rs          pub mod domain; pub mod decoder; pub mod store;
src/main.rs         the indexer   -- uses solana_indexer::{decoder, store}
src/bin/api.rs      the API       -- uses solana_indexer::store
```

Two consequences, both good:

1. **The layering rule is now enforced by the compiler across processes.** No
   binary can reach "up" past `store` to a `sqlx` type that `domain` owns,
   because `domain` is a public module of a crate neither of them controls.
2. `use solana_indexer::…` is explicit about the dependency. You can see at the
   top of each file exactly how much of the system it touches.

`default-run = "solana-indexer"` in `Cargo.toml`, because `cargo run` refuses to
guess between two binaries.

## Why a second process and not a second task

`tokio::spawn` inside the indexer would have been shorter. It would also mean:

- one slow query holds a worker thread, and under enough of them, ingest stalls
- `Ctrl-C` stops both, so you cannot restart the API without stopping ingestion
- a panic in a handler (or an OOM from a huge response) takes the indexer with it

Different failure domains get different processes. The API can crash all day and
the checkpoint keeps advancing; the indexer can restart and the API keeps
answering from the last committed batch.

## Decision 1 — status codes are the contract

```rust
enum ApiError {
    Unavailable(&'static str),   // 503 -- retry
    NotFound(&'static str),      // 404 -- do not retry
    Internal(sqlx::Error),       // 500 -- log it, tell the client nothing
}
```

Handlers return `Result<Json<T>, ApiError>`; **one** `IntoResponse` impl turns
that into an HTTP response. Handlers never touch a `StatusCode`, so the mapping
cannot drift endpoint by endpoint.

Two details that matter more than they look:

- **503 does not mean 500.** 503 says "try again"; 500 says "this request is
  broken". A load balancer and a retrying client behave differently, and if you
  return 500 for "the database is down" you have taught every client the wrong
  thing.
- **500 returns `"internal error"`, not the `sqlx` message.** Database errors
  leak table names, hostnames, and query fragments. The real error goes to the
  log, where only you can see it.

```rust
tracing::error!("database error: {e}");
(status, Json(json!({ "error": "internal error" })))
```

## Decision 2 — `amount` is a string, and it must be

```json
{"amount": "20000000"}
```

Not `20000000`. JSON numbers are IEEE-754 doubles in every browser, in Node, and
in `JSON.parse`. Above 2^53 (≈9.007×10^15) they are **silently rounded** — no
error, no warning, just the wrong number. A `u64` token amount reaches
1.8×10^19, which is 2,000× past that limit.

```rust
amount::text as amount,   // SQL: render the numeric as text
amount: String,           // Rust: serialise it as a JSON string
```

Every serious chain API does this. When someone's dashboard shows a balance that
is off by a few tokens on large holdings, this is usually why.

## Decision 3 — keyset pagination, not `OFFSET`

```sql
where (slot, signature, ix_index) < ($1, $2, $3)
order by slot desc, signature desc, ix_index desc
limit $4
```

`(a,b,c) < (x,y,z)` is a **row comparison** — lexicographic, exactly matching the
`ORDER BY`. So the `WHERE` and the `ORDER BY` describe the same total order, and
"the next page" is well defined even while rows are being inserted.

Why not `offset 100000`:

| | `OFFSET` | keyset |
|---|---|---|
| cost of page N | walks N rows | O(log n) seek |
| new rows arriving | page shifts, duplicates | stable |
| index | must sort | uses the index directly |

The cost is that a client must carry a cursor. That is a feature: it makes the
page boundary explicit instead of a position that depends on when you asked.

### The index has to match, or none of this is true

```sql
create index token_transfers_keyset_idx
    on token_transfers (slot desc, signature desc, ix_index desc);
```

Postgres will use exactly one index for the ordering, and the key columns must
match the `ORDER BY` **in order and direction**. The day-2 index on `(slot desc)`
was enough until the cursor gained a second column.

This failure is invisible: the query returns the **right rows, slowly**. You find
out at ten million rows, not at seventy.

## The one-statement trick for optional filters

```sql
where ($1::text is null or mint = $1)
  and ($2::text is null or authority = $2)
  and ($3::bigint is null
       or (slot, signature, ix_index::int4) < ($3, $4::text, $5::int4))
```

When the caller omits a filter we bind `NULL`, the left side is `true`, and the
comparison short-circuits. One prepared statement covers all eight combinations
of filters and cursor — no `format!`, no `Vec<&str>` of conditions, no injection
surface.

The alternative (`WHERE 1=1` plus string concatenation) is the single most common
way SQL injection is born. Not because people are careless, but because building
SQL from strings feels natural right up until it isn't.

## What `/health` actually tells you

Ours returned `"staleness_seconds": 364786` — **four days** — while `/stats`
reported a healthy 70 rows and the process was fine. Both true, and that is the
point:

- `last_slot` is chain position. `staleness` is wall-clock since the last commit.
- A quiet chain and a stuck indexer look identical from here. Neither number can
  tell them apart without asking the chain for its current tip.
- Real lag is `chain_tip − last_slot`, which needs an RPC call or a `tip_slot`
  column the indexer maintains. **Day 6.** Until then, `/health` answers "is the
  database reachable and when did we last commit", which is honest, and less
  than it sounds.

The `tokio::time::timeout(2s)` around the ping is not decoration: a **hung**
database is not a healthy one, and without a timeout the health check hangs too,
so the load balancer declares you dead by timing out — same verdict, thirty
seconds later, with no log line explaining why.

## The 404 I could not fully justify

```rust
if rows.is_empty() {
    return Err(ApiError::NotFound("no transfers for that signature"));
}
```

A 404 should mean "I have never heard of this". But we store only *transfers*,
not *transactions*, so an empty result conflates:

- "that transaction exists and contained no token transfers"
- "that transaction does not exist, or I never indexed it"

Both are 404 today. Fixing it needs a `transactions` table so the API can say
"known transaction, zero transfers" (200 with `[]`) versus "unknown" (404).
Written down because it is the kind of thing a reviewer will find.

## What this API does not have (yet)

- no auth, no rate limiting — it is bound to `127.0.0.1` and that is the only
  thing protecting it
- no CORS — the dashboard is day 7 and will need it
- no caching — every request hits Neon
- no `/metrics` — day 6
- `count(distinct …)` in `/stats` is a full scan, fine at 70 rows, not at 10M

## Tests

```
decoder   6 tests
api       1 test    limit_is_clamped_at_both_ends
```

The API test is pure — `clamp_limit` takes an `Option<i64>` and returns an
`i64`, so it needs no database, no server, and no async. **That is the shape of a
cheap test**, and it covers a real bug: `?limit=0` returns an empty page forever,
and `?limit=10000000` lets a stranger cost you money.

## Exercises

### 1. Prove the index is used
```bash
psql "$DATABASE_URL_DIRECT" -c "explain analyze
  select * from token_transfers
   where (slot, signature, ix_index::int4) < (524620264,'z',0)
   order by slot desc, signature desc, ix_index desc limit 10;"
```
Look for `Index Scan` vs `Seq Scan + Sort`. Then drop the keyset index and run it
again. Seventy rows will not show a difference — say so honestly, then raise
`limit` and watch the row count in the plan.

### 2. Break the cursor order
Swap `before_slot` and `before_ix_index` in the `.bind()` chain. The endpoint
still returns `200` with a plausible page. Explain why no test caught it, and
what test would have.

### 3. Make `/health` lie
Point `DATABASE_URL` at a host that accepts TCP and never answers. Watch the
2-second timeout turn into a 503 instead of a hang. Then remove the timeout and
see what your load balancer would have done.

### 4. Read one page with `jq`
```bash
curl -s 'localhost:8080/transfers?limit=1' | jq -r '.[0].amount' | wc -c
```
Then compare with what `JSON.parse` gives you in Node for a 19-digit amount.

## Checkpoint

1. Why does the API need `lib.rs` when the indexer did not?
2. Why is `amount` a string in JSON?
3. What exactly does `(slot, signature, ix_index) < ($1,$2,$3)` guarantee that
   `offset` does not?
4. Why does `503` exist when `500` would "work"?
5. `/health` says `staleness_seconds: 364786` and `ok: true`. Is that a bug?
6. Why is the keyset index declared with `desc` on every column?

## Where we are

```
gRPC → bucket → decode → batch → Postgres → API → curl
```

Every arrow is real and every arrow is verifiable. What is missing is being able
to tell whether any of it is *healthy* without squinting at logs — that is day 6,
and it is what turns this from a demo into something you would leave running.
