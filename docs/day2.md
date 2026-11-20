# Day 2 — bytes into meaning

Day 1 gave us a signature and a slot. Neither is useful: a signature is a hash,
and a slot is a timestamp. Today we open the transaction and read what happened
inside it.

**Result:** a transfer is now `{mint, from, to, authority, amount}` — data you
can build a product on.

## Two new files, and why

```
src/domain.rs    pure types. No crate imports at all.
src/decoder.rs   bytes -> events. Pure functions.
src/main.rs      the wiring. The only file that knows gRPC exists.
```

This is the layering rule from the architecture doc, made real:

> domain and decoder never import a vendor crate. If a `sqlx` or `yellowstone`
> type appears in `domain.rs`, the design has leaked.

Why it pays: `decoder.rs` has **6 unit tests that need no network, no API key,
and no database.** They run in 0.00s. That's only possible because decoding is a
pure function of bytes.

## How decoding works — four steps

Every Solana decoder is the same four steps:

**1. Which program?** `ix.program_id` — base58 string.
**2. Which instruction?** `ix.data[0]`, the **discriminator**. One byte that says
"this is a transfer" (`3`) or "this is a transferChecked" (`12`).
**3. What are the arguments?** Fixed offsets after the discriminator. For both
transfer variants: 8 bytes, **little-endian** u64.

```
0x03 | 0x00 0xE4 0x0B 0x54 0x02 0x00 0x00 0x00
 ▲    └─────────────────┬──────────────────┘
 │                      └── 10,000,000 (LE u64)
 └── discriminator: Transfer
```

**4. Which accounts?** By **position**, in the order the program defines:
- `Transfer` → `[source, destination, authority]`
- `TransferChecked` → `[source, mint, destination, authority]`

Step 4 is the fragile one. If a program reorders accounts in an upgrade, a
hand-written decoder reads the wrong account **silently** — plausible base58,
wrong meaning. That's why production indexers generate decoders from an IDL.
We hand-write here deliberately, so you understand what the generated code is
doing, and can say why both exist.

## The trap nobody warns you about: v0 transactions

Your first instinct is:

```rust
let program = message.account_keys[ix.program_id_index];
```

That is **wrong on modern Solana**, and it fails silently.

A versioned (v0) transaction moves some accounts into **address lookup tables**
to save space. The message's `account_keys` then contains only the *static*
keys. The rest arrive separately, in `meta.loaded_writable_addresses` and
`meta.loaded_readonly_addresses`.

The runtime concatenates them in this exact order:

```
[ static account_keys ][ loaded writable ][ loaded readonly ]
```

and every instruction index points into that **combined** list. Skip the
concatenation and every index past the static ones is shifted — you get valid
base58 strings for accounts that were never involved in the transaction.

Our `extract_instructions()` does the concatenation:

```rust
let mut keys  = message.account_keys.clone();
keys.extend(meta.loaded_writable_addresses);
keys.extend(meta.loaded_readonly_addresses);
```

This is the single most valuable thing to know from day 2, and almost nobody
mentions it in tutorials.

## Live result

```
$ cargo run
INFO connecting to gRPC at https://laserstream-devnet-ewr.helius-rpc.com
INFO writing 3 transfers | mint=4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU amount=1000 from=8CvwyW7...
INFO writing 1 transfers | mint=? amount=10724448 from=8AnqSPLDLU5gPpEpKs2zGBRHJYW11M1F2EwAwqYt4XbW
INFO producer finished: 300 transactions in 16.61s (18/s)
INFO consumer finished: 300 txns in, 47 transfers decoded, 47 kept, checkpoint = slot 524279051
```

Three things to notice:

1. **47 out of 300.** Most transactions get filtered by the decoder. That's
   normal and correct — a transaction can mention the token program and still
   contain nothing we understand.
2. **`mint=?`** on some rows. Those are legacy `Transfer` instructions, which
   genuinely do not carry the mint. Getting it needs a lookup of the token
   account's owner — an RPC call, a cache, or a willingness to skip. This is a
   real data-quality tradeoff, and now you know why `TransferChecked` exists.
3. **Batches of 1–4, not 100.** On devnet, transfers arrive slowly, so the
   **500ms timer** is what flushes them. This is the timer from day 0 earning
   its keep. On mainnet the size trigger would dominate.

## Exercises

### 1. Add `MintTo` (easy, 10 minutes)
`MintTo` has discriminator `7`. Data: `[7][amount: u64]`.
Accounts: `[mint, destination, authority]`.
Add a `mint_to` branch, a `TokenMint` domain type, and a test. This is the
exercise that makes the pattern click.

### 2. Why is `amount` raw?
`amount=1500000` with `decimals=6` means **1.5 tokens**, not 1.5 million.
Where should the conversion happen: in the decoder, in the database, or in the
API? Decide, and write down why. (Hint: what happens if you later index a token
whose decimals you got wrong?)

### 3. Make the `mint=?` gap visible
Count legacy transfers separately and log the ratio. Then decide: skip them,
store them with a null mint, or resolve them. All three are defensible; choosing
without measuring is not.

### 4. Prove the pipeline still has backpressure
Set `MAX_BATCH` to `5` and `DB_WRITE_COST` to `500ms`. Watch the queue. Nothing
about decoding changed the day-0 design — confirm that for yourself.

## Checkpoint

1. What are the four steps every decoder follows?
2. What is a discriminator, and why one byte?
3. Why is `TransferChecked` preferred over `Transfer` if you're an indexer?
4. Why does `account_keys[ix.program_id_index]` break on v0 transactions?
5. Why is `decoder.rs` easy to test while the producer isn't?
6. Why little-endian? What would happen if you read it backwards?

## Where we are

Real transactions → real decoded events → batches → **a `sleep(200ms)` pretending
to be Postgres.**

Everything works except the part that keeps the data. That's day 3, and it's
mostly SQL.
