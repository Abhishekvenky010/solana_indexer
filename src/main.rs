//! Day 0 -- "the fire hose into the drain"
//!
//! Solana produces transactions faster than Postgres can store them.
//! This program is the smallest possible version of that problem:
//!
//!   PRODUCER (fire hose)  -->  CHANNEL (bucket)  -->  CONSUMER (drain)
//!
//! Run it, watch the numbers, then do the exercises in docs/day0.md.
//! Every piece of the real indexer is just a bigger version of this file.

use std::time::Duration;

use tokio::sync::mpsc;
use tracing::{info, warn};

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
// PRODUCER -- the fire hose. In the real thing: Yellowstone gRPC stream.
// ---------------------------------------------------------------------------

async fn produce(tx: mpsc::Sender<Txn>) {
    let mut blocked_at = None;
    let mut peak_depth = 0usize;

    for i in 0..TOTAL_ITEMS {
        let txn = Txn::fake(i);

        // .await here is the magic. If the bucket is full, the producer
        // PAUSES. That is backpressure -- the hose slows down to match the drain.
        tx.send(txn).await.expect("consumer died");

        // depth = how many items are waiting in the bucket right now
        let depth = CHANNEL_SIZE - tx.capacity();
        peak_depth = peak_depth.max(depth);
        if depth == CHANNEL_SIZE && blocked_at.is_none() {
            blocked_at = Some(i);
            warn!("bucket FULL at item {i} -- producer is now waiting on the drain");
        }

        if i % 25 == 0 {
            info!("produced {i:>3}  (bucket depth {depth}/{CHANNEL_SIZE})");
        }

        tokio::time::sleep(PRODUCE_EVERY).await;
    }

    info!(
        "producer finished: sent {TOTAL_ITEMS} txns, peak bucket depth {peak_depth}/{CHANNEL_SIZE}, first blocked at {:?}",
        blocked_at
    );
    // Dropping `tx` closes the channel, which is how the consumer knows to stop.
}

// ---------------------------------------------------------------------------
// CONSUMER -- the drain. In the real thing: decode + batch + INSERT to Postgres.
// ---------------------------------------------------------------------------

async fn consume(mut rx: mpsc::Receiver<Txn>) {
    let mut batch: Vec<Txn> = Vec::with_capacity(MAX_BATCH);
    let mut batch_no = 0usize;
    let mut total_written = 0usize;
    let mut last_slot = 0u64; // the "checkpoint"

    // Fires every FLUSH_EVERY. Interval's first tick is immediate,
    // so we burn it once before the loop to avoid a spurious flush.
    let mut ticker = tokio::time::interval(FLUSH_EVERY);
    // While we're busy writing, ticks pile up. Default behaviour is "Burst":
    // the moment we're free, all the missed ticks fire at once and we flush
    // a nearly-empty batch repeatedly. "Skip" is what a real flush timer wants.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    loop {
        tokio::select! {
            // Branch 1: new data arrived
            maybe = rx.recv() => {
                match maybe {
                    Some(txn) => {
                        last_slot = txn.slot;
                        batch.push(txn);

                        if batch.len() >= MAX_BATCH {
                            write_batch(&mut batch, &mut batch_no, &mut total_written).await;
                        }
                    }
                    // Every producer hung up and the bucket is empty -> we're done.
                    None => {
                        write_batch(&mut batch, &mut batch_no, &mut total_written).await;
                        break;
                    }
                }
            }

            // Branch 2: timer fired -- flush a partial batch so it isn't stuck
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    info!("timer fired -> flushing partial batch");
                    write_batch(&mut batch, &mut batch_no, &mut total_written).await;
                }
            }
        }
    }

    info!(
        "consumer finished: wrote {total_written} rows in {batch_no} batches, checkpoint = slot {last_slot}"
    );
}

/// Pretend to persist a batch. In the real indexer this is one `sqlx` call:
///     INSERT INTO pump_fun_trades (...) VALUES (...), (...) ON CONFLICT DO NOTHING
async fn write_batch(batch: &mut Vec<Txn>, batch_no: &mut usize, total: &mut usize) {
    if batch.is_empty() {
        return;
    }

    *batch_no += 1;
    let n = batch.len();
    let first = batch.first().map(|t| t.signature.clone()).unwrap_or_default();
    let last = batch.last().map(|t| t.signature.clone()).unwrap_or_default();

    info!("batch #{batch_no}: writing {n} rows  ({first} .. {last})");

    tokio::time::sleep(DB_WRITE_COST).await; // <- slow drain lives here

    *total += n;
    batch.clear();
}
