# Day 1 — the real hose

Day 0 used fake transactions. Today we swap them for real Solana ones.

Nothing else changes. Same bucket, same carrier, same drain. **Only the
producer changes** — which is the whole point of splitting them up.

## Run it

You need a gRPC endpoint. Any of these give a free one:

- **Helius** — free tier, gives you a URL and an API key
- **Triton** — free devnet endpoint
- **QuickNode** — Yellowstone add-on

Put it in `.env`:

```
GRPC_URL=https://your-endpoint-here
GRPC_X_TOKEN=your-key-if-they-use-one
```

Then:

```bash
cargo run
```

Expected output:

```
INFO starting: fire hose -> bucket -> drain
INFO connecting to gRPC at https://...
INFO got a transaction slot=351234567 tx=3xK9...
INFO got a transaction slot=351234567 tx=5mQ2...
INFO writing 25 rows  (from 3xK9...)
...
INFO producer finished: 300 real transactions in 2.14s (140/s)
```

If `GRPC_URL` is empty, it quietly falls back to mock mode, so the program
always runs.

If the connection fails you'll get a chain ending in something like
`Connection refused` — that's a URL/token problem, not a code problem.

## What actually changed

Compare `produce_mock` and `produce_grpc` — they're next to each other.

| | day 0 (mock) | day 1 (gRPC) |
|---|---|---|
| loop | `for i in 0..300` | `while let Some(update) = stream.next().await` |
| pacing | `sleep(2ms)` | none — the network decides |
| errors | impossible | `?` — a stream can fail |
| the send | `tx.send(...).await` | **identical** |

Three things worth understanding in `produce_grpc`:

**1. `stream.next().await` is the same `.await` as the producer's `send`.**
Both mean "pause here until there's something to do." Day 0's backpressure and
day 1's reading are the same mechanism. You already know this keyword.

**2. The `sink` must stay alive.**
`let (_sink, mut stream) = ...` — the underscore keeps it alive without warning
about it being unused. If you drop it, the server closes the subscription and
your stream ends silently. This is a very common bug, and a good interview
anecdote.

**3. Messages are a box with a label.**
`UpdateOneof` is a Rust `enum`: each message is one of `Transaction`, `Slot`,
`BlockMeta`, `Ping`... Only some are transactions, so we skip the rest:

```rust
let Some(UpdateOneof::Transaction(update)) = message?.update_oneof else {
    continue;
};
```

`continue` = "this one isn't for me, go around the loop again."

## Exercises

### 1. Filter to one program
Right now you get every non-vote transaction on the chain. Add a program filter
so you only get Pump.fun activity:

```rust
SubscribeRequestFilterTransactions {
    vote: Some(false),
    failed: Some(false),
    account_include: vec!["6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P".to_string()],
    ..Default::default()
}
```

Run again. The rate drops a lot. **Why is filtering at the server better than
filtering after you receive it?** (Hint: what crosses the network, and who pays
for it.)

### 2. Watch backpressure on the real hose
Set `CHANNEL_SIZE` to `1` and `DB_WRITE_COST` to `500ms`. Run.

Now watch the producer's reported rate against the consumer's. What happened,
and what would happen if this ran for an hour?

### 3. Remove the vote filter
Delete `vote: Some(false)`. Run for 30 seconds.

Vote transactions are the majority of the chain. You'll see the rate explode.
Now you understand why every indexer filters first and parses second — **the
cheapest work is the work you never receive.**

### 4. Measure honestly
Run it 3 times. Note the rate each time. Is it stable? What varies it — the
endpoint, the time of day, your network, batch size?

Write the numbers down. These are the first entries in your README table.

## Checkpoint

You should be able to explain:

1. Why does `produce_grpc` have no `sleep()`, while `produce_mock` does?
2. What happens if you drop `_sink`?
3. What is `UpdateOneof`, and why doesn't every message become a `Txn`?
4. Why filter at the server instead of after receiving?
5. In day 0, the producer controlled the pace. Today, who does?

## Where we are

We have: real transactions, real signatures, real slots — flowing through the
same bucket into the same batching writer.

We do **not** have: the actual contents of those transactions, or a database.
A signature and a slot are not very useful yet.

Day 2 is decoding: turning those bytes into "this wallet bought 2.3 SOL of
this token."
