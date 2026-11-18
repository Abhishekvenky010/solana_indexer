//! Day 0 -- "the fire hose into the drain"
//!
//! Solana produces transactions faster than Postgres can store them.
//! This program is the smallest possible version of that problem:
//!
//!   SOLANA (the fire hose, endless, fast)
//!        |
//!   PRODUCER (your code, holding the hose)
//!        |
//!        v
//!   CHANNEL (a bucket, holds only 8 items)
//!        |
//!   CONSUMER (your code, carrying water to the drain)
//!        |
//!        v
//!   POSTGRES (the drain, slow)
//!
//! Run it, watch the numbers, then do the exercises in docs/day0.md.
//! Every piece of the real indexer is just a bigger version of this file.

use std::time::Duration;

use tokio::sync::mpsc;
use tracing::info;

// ---------------------------------------------------------------------------
// Knobs. Change these and re-run -- that is the entire exercise.
// ---------------------------------------------------------------------------

/// How often the "chain" hands us a new transaction.
const PRODUCE_EVERY: Duration = Duration::from_millis(2);

/// How many transactions we simulate in total.
const TOTAL_ITEMS: usize = 300;

/// The bucket size. THIS IS THE MOST IMPORTANT NUMBER IN THE FILE.
/// Small = producer gets held back early (safe, slower).
/// Large = absorbs bigger bursts (faster, eats memory).
const CHANNEL_SIZE: usize = 8;

/// Write to the DB when the batch reaches this size...
const MAX_BATCH: usize = 25;

/// ...or when this much time passes, whichever comes first.
/// (Without the timer, a slow trickle of events would sit in memory forever.)
const FLUSH_EVERY: Duration = Duration::from_millis(500);

/// Pretend one INSERT/batch takes this long. This is what makes the drain slow.
const DB_WRITE_COST: Duration = Duration::from_millis(200);

// ---------------------------------------------------------------------------
// The data that flows through the pipe
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Txn {
    slot: u64,
    signature: String,
}

impl Txn {
    fn fake(i: usize) -> Self {
        // In the real indexer this comes off a gRPC stream.
        Self {
            slot: 100 + (i as u64 / 3), // ~3 txns per slot
            signature: format!("sig{:05}", i),
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    info!("starting: fire hose -> bucket -> drain");
    info!("bucket holds {CHANNEL_SIZE} items, DB write costs ~{DB_WRITE_COST:?}");

    // This is the bucket. `mpsc` = multi-producer, single-consumer channel.
    // It is BOUNDED: when full, `send()` waits instead of eating all RAM.
    let (tx, rx) = mpsc::channel::<Txn>(CHANNEL_SIZE);

    // Run the producer and consumer at the same time. This is the whole point:
    // they are independent and neither blocks the other's *thinking*.
    let producer = tokio::spawn(produce(tx));
    let consumer = tokio::spawn(consume(rx));

    // `join!` waits for both. If either panics we'd see it here.
    let _ = tokio::join!(producer, consumer);

    info!("done. in the real indexer the program would keep running forever.");
}

// ---------------------------------------------------------------------------
// PRODUCER -- your hand, holding the hose. (Real thing: Yellowstone gRPC.)
// ---------------------------------------------------------------------------
//
// That's it. Six lines. Read them slowly.
//
//   line 1: ask the bucket for space. If it's full, .await PAUSES this whole
//           function until someone takes an item out. That pause is backpressure.
//   line 2: pretend we just got a transaction from Solana.
//   line 3: the hose produces one drop every 2ms.
//
// When the loop ends, `tx` is dropped, which tells the consumer "no more data".
async fn produce(tx: mpsc::Sender<Txn>) {
    for i in 0..TOTAL_ITEMS {
        tx.send(Txn::fake(i)).await.expect("consumer died");
        tokio::time::sleep(PRODUCE_EVERY).await;
    }
}

// ---------------------------------------------------------------------------
// CONSUMER -- the carrier. Decides WHEN to make a trip to the drain.
// ---------------------------------------------------------------------------
//
// Layer 0 would be 3 lines: read one, write one, repeat.
//   while let Some(txn) = rx.recv().await { write_batch(txn).await; }
//
// We add two things on top:
//   * a PILE (batch) so one trip carries many rows instead of one
//   * a TIMER so a small pile still gets carried instead of sitting forever
//
// `select!` is how we watch both at once: the bucket and the clock.
async fn consume(mut rx: mpsc::Receiver<Txn>) {
    let mut batch: Vec<Txn> = Vec::with_capacity(MAX_BATCH);
    let mut total_written = 0usize;
    let mut last_slot = 0u64; // the checkpoint: the last row we actually wrote

    // Fires every FLUSH_EVERY. The first tick is immediate, so we burn it once.
    let mut ticker = tokio::time::interval(FLUSH_EVERY);
    // While we're busy writing, ticks pile up. The default ("Burst") fires all
    // of them at once when we're free, flushing nearly-empty batches. Skip them.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    loop {
        tokio::select! {
            // ---------------- door 1: something arrived in the bucket ----------
            maybe = rx.recv() => {
                match maybe {
                    Some(txn) => {
                        last_slot = txn.slot;
                        batch.push(txn);

                        // pile is full -> make a trip
                        if batch.len() >= MAX_BATCH {
                            total_written += write_batch(&mut batch).await;
                        }
                    }
                    // Producer is gone AND the bucket is empty -> we're done.
                    None => {
                        total_written += write_batch(&mut batch).await;
                        break;
                    }
                }
            }

            // ---------------- door 2: the clock ticked -------------------------
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    total_written += write_batch(&mut batch).await;
                }
            }
        }
    }

    info!("consumer finished: wrote {total_written} rows, checkpoint = slot {last_slot}");
}

// ---------------------------------------------------------------------------
// WRITE_BATCH -- the trip. Decides HOW the data gets saved.
// ---------------------------------------------------------------------------
//
// Two jobs, in this order: 1) save the pile, 2) empty the pile.
// Never swap them. "Forget, then save" loses data with no error.
//
// Returns how many rows it wrote, so the caller can keep a total.
async fn write_batch(batch: &mut Vec<Txn>) -> usize {
    if batch.is_empty() {
        return 0;
    }

    let n = batch.len();
    // The signature is the idempotency key on day 3: (signature, ix_index) is
    // the primary key, so replaying a batch can never create duplicates.
    let first = &batch[0].signature;
    info!("writing {n} rows  (from {first})");

    // On day 3 this becomes, inside ONE transaction:
    //   INSERT ... ON CONFLICT DO NOTHING   (the rows)
    //   UPDATE indexer_state SET last_slot  (the checkpoint)
    //   COMMIT                              (both or neither)
    tokio::time::sleep(DB_WRITE_COST).await;

    batch.clear(); // empty the pile, keep the memory for the next trip
    n
}
