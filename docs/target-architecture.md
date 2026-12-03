# Target architecture

> Status: **target**, not current. Revised as we build.
> Current state: day 5 (gRPC → decode → Neon; read-only axum API; Next.js dashboard).
> Update this file whenever reality diverges from it. That's the point of it.

## 1. The whole system

```
                        ┌──────────────────────────────────────────┐
                        │            SOLANA MAINNET                │
                        └────────┬───────────────────┬─────────────┘
                                 │                   │
                     Yellowstone gRPC           JSON-RPC
                      (live stream)          (gap backfill)
                                 │                   │
                                 ▼                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│  ONE RUST BINARY (VPS, systemd)                                        │
│                                                                        │
│   ┌───────────────┐          ┌────────────────┐                        │
│   │ gRPC producer │          │ RPC backfill   │                        │
│   │ (confirmed)   │          │ (missing slots)│                        │
│   └───────┬───────┘          └───────┬────────┘                        │
│           │                          │                                 │
│           └────────────┬─────────────┘                                 │
│                        ▼                                               │
│            ╔═══════════════════════════╗                               │
│            ║  bounded channel (bucket) ║   ← backpressure lives here   │
│            ╚═════════════╤═════════════╝                               │
│                          ▼                                             │
│   ┌──────────────────────────────────────────────────┐                 │
│   │ PIPELINE                                         │                 │
│   │  decode → batch → write rows + checkpoint        │                 │
│   │             └── on failure → DLQ                 │                 │
│   └───────────────┬──────────────────────┬───────────┘                 │
│                   │                      │                             │
│                   │ rows+checkpoint      │ counters                    │
│                   │ (ONE transaction)    ▼                             │
│                   │              ┌────────────────┐                     │
│                   │              │ /metrics :9090 │                     │
│                   │              └───────┬────────┘                     │
│                   ▼                      │                             │
│   ┌───────────────────────────┐          │                             │
│   │ Axum API  :8080           │          │                             │
│   │ /health /stats /trades    │          │                             │
│   └───────────┬───────────────┘          │                             │
└───────────────┼──────────────────────────┼─────────────────────────────┘
                │                          │
                ▼                          ▼
      ┌──────────────────┐        ┌──────────────────┐
      │  POSTGRES (Neon) │        │ Prometheus +     │
      │                  │        │ Grafana          │
      │  pump_fun_trades │        └──────────────────┘
      │  indexer_state   │
      │  dlq             │
      └────────┬─────────┘
               │  read by API
               ▼
      ┌──────────────────┐
      │  Next.js         │  ← what a visitor sees
      │  dashboard       │
      └──────────────────┘
```

## 2. One transaction, end to end

1. Validator commits a block; the gRPC provider pushes non-vote, non-failed,
   confirmed transactions matching our filters.
2. **gRPC producer** receives it, base58-encodes the signature, builds a `Txn`,
   and `send().await`s it into the bucket. If the bucket is full, it waits.
3. **Pipeline** takes it out, picks the decoder for the program ID.
4. **Decoder** turns bytes into a domain event: `{mint, trader, is_buy,
   sol_amount, token_amount}`. Unparseable → DLQ with reason + payload.
5. **Batcher** holds events until 500 rows or 1 second.
6. **Writer** opens a transaction, inserts the rows with
   `ON CONFLICT (signature, ix_index) DO NOTHING`, updates `indexer_state.last_slot`,
   and commits. Rows and checkpoint land together or not at all.
7. **Metrics** record lag (chain slot − indexed slot), queue depth, rows/sec,
   DLQ rate.
8. **API** reads Postgres; **dashboard** reads the API. Nothing user-facing
   ever touches the ingestion path.

## 3. Layers, and what each one is allowed to know

```
        ┌───────────────────────────────────────────┐
        │  domain/     Txn, Trade, Swap — pure data │  knows nothing
        └───────────────────┬───────────────────────┘
                            │
        ┌───────────────────▼───────────────────────┐
        │  ports/      traits: Source, Decoder,     │  knows nothing
        │              Store, Notifier              │  about vendors
        └───────────────────┬───────────────────────┘
                            │ implemented by
        ┌───────────────────▼───────────────────────┐
        │  adapters/   grpc, rpc, pump_fun, spl,    │  knows vendors
        │              postgres, telegram          │
        └───────────────────────────────────────────┘
```

Rule: **domain and ports never import a vendor crate.** If a `sqlx` type
appears above the adapters layer, the design has leaked.

### Layers are a rule, not a folder tree

That diagram describes *dependency direction*. It is not an instruction to create
those directories. Today the whole indexer is four files:

```
src/domain.rs    the domain layer       imports: nothing
src/decoder.rs   a port + its impl      imports: domain only
src/store.rs     an adapter             imports: sqlx, domain
src/main.rs      composition root       imports: everything, owns the wiring
```

Same discipline, less furniture. The rule is testable, which is the point:

```bash
grep -n '^use' src/domain.rs     # must print nothing
grep -n '^use' src/decoder.rs    # must only mention crate::domain
```

A file becomes a folder when it **needs children**, not when a diagram says it
should:

| When | What splits | Why |
|---|---|---|
| day 4 ✅ | `src/lib.rs` + `src/bin/api.rs` | two binaries need a shared crate; read path must not share a process with the write path |
| day 6 | `decoder.rs` → `decoder/{mod,spl_token,pump_fun,accounts}.rs` | three programs to decode, not one |
| day 7+ | `store.rs` → `store/{mod,transfers,state}.rs` | several tables, each with its own queries |

Directories created before the code that fills them are scaffolding for a shape.
Every one is a claim you have to defend — "why is `buffer` its own layer?" — and
the weakest possible answer is "because that's how the pattern goes". Structure
should follow the code that exists.

This is a decision to state out loud in the README, because it is the first
thing a reviewer notices when comparing this repo to a larger one.

## 4. Data model

```
pump_fun_trades                    indexer_state
┌──────────────────────────┐       ┌────────────────────┐
│ PK signature             │       │ PK id = 1          │
│ PK ix_index              │       │    last_slot       │
│    slot                  │       │    last_signature  │
│    block_time            │       │    updated_at      │
│    mint                  │       └────────────────────┘
│    trader                │        one row. written in the
│    is_buy                │        same tx as the rows.
│    sol_amount            │
│    token_amount          │       dlq
│    program_id            │       ┌────────────────────┐
│    inserted_at           │       │ PK id              │
└──────────────────────────┘       │    slot            │
 idx (mint, slot desc)             │    signature       │
 idx (slot desc)                   │    reason          │
                                   │    payload jsonb   │
                                   │    created_at      │
                                   └────────────────────┘
```

The `(signature, ix_index)` primary key is the **idempotency key**. It is what
makes replaying a batch safe, and therefore what makes at-least-once delivery
acceptable.

## 5. What lives where

| Box | Crate | Day | Why it exists |
|---|---|---|---|
| gRPC producer | `yellowstone-grpc-client` | 1 ✅ | live, low-latency source |
| RPC backfill | `reqwest` + JSON-RPC | 7 | re-read slots the stream lost |
| bucket | `tokio::sync::mpsc` | 0 ✅ | decouple fast source from slow sink |
| decoders | `bs58`, borsh/IDL | 2 | bytes → domain events |
| store | `sqlx` + Postgres | 3 | durable, queryable |
| DLQ | same DB | 6 | nothing disappears silently |
| metrics | `metrics` + prometheus exporter | 5 | know when you're falling behind |
| API | `axum` | 8 | serve the data |
| dashboard | Next.js + TS | 9 | make it visible |

## 6. Deliberately not in scope

Saying no is part of the design. Written down so it can be defended:

- **Multi-chain.** One chain, done properly.
- **Kafka.** The channel plus a checkpoint is enough at this volume. Kafka buys
  replay and multiple consumers; we have neither requirement yet.
- **Exactly-once delivery.** Impossible end to end. We get effectively-once
  *effects* via idempotent writes, which is the honest version.
- **Reorg rollback.** We index `confirmed`, not `finalized`, and record the slot,
  so a reorg is *detectable*. Automatic rollback is future work and is written up
  as a known limitation rather than pretended away.
- **Kubernetes.** One binary, one VPS, systemd. Complexity you can't justify
  is a liability, not a feature.

## 7. Known limitations (update as we go)

- Restart mid-batch loses up to one batch of in-memory events. Bounded, and the
  gap is recoverable by backfill.
- Single writer. Postgres write throughput is the ceiling; partitioning is the
  escape hatch.
- Decoders are hand-written per protocol and can break when a program upgrades.
- No automatic reorg rollback. Slot *regressions* are counted, not corrected.
- Gap detection is partial: the stream is filtered, so an absence of updates is
  not proof of a gap. `indexer_slot_distance_total` measures distance between
  updates; `indexer_resume_fallbacks_total` counts the one hole we can prove
  (checkpoint older than the provider's retention window).
- The DLQ is a file on the indexer's disk, not a shared durable store. Replay is
  manual (`cargo run --bin replay_dlq`) and only idempotent, not exactly-once.
- A DLQ write advances the checkpoint because the rows are durable on disk, not
  because they are in Postgres. `indexer_dlq_written_total > 0` means the
  database and the table disagree until replay runs.
