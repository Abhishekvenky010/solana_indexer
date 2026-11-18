# solana-indexer

> TODO(you): replace this with the result, once you have 72h of data.
> Example of the shape we're aiming for:
>
> **Indexed 4.2M mainnet transactions over 72 hours at 340 tx/s sustained,
> p99 ingestion lag under 900ms, 0 rows lost.**

A Solana transaction indexer in Rust: streams blocks from Yellowstone gRPC,
decodes Pump.fun and SPL token activity, and persists it to Postgres with
idempotent writes and a crash-safe checkpoint. An Axum API and a Next.js
dashboard sit on top.

Architecture notes and decisions: [`ARCHITECTURE.md`](ARCHITECTURE.md) (day 10).
Day-by-day build log: [`docs/`](docs/).

---

## Status

| Phase | State |
|---|---|
| Day 0 — producer/consumer core | done, see [`docs/day0.md`](docs/day0.md) |
| Day 1 — gRPC ingest | not started |
| Day 2 — Pump.fun + SPL decoding | not started |
| Day 3 — Postgres persistence | not started |
| Day 4 — API | not started |
| Day 5 — dashboard | not started |

<!-- As you finish each phase, move it here and add the measured numbers.
     Numbers > adjectives. Always. -->

## Quick start

```bash
cp .env.example .env      # add your Neon DATABASE_URL
./scripts/migrate.sh      # create tables
cargo run                 # day 0: see docs/day0.md
```

## Layout

```
src/
  main.rs            // entry point (day 0 toy -> real indexer)
  ...                // grows as we go; nothing is added before it's needed
migrations/          // SQL schema
docs/                // build log + exercises
scripts/             // migration helper
```

## License

MIT
