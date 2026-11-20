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

use anyhow::{Context, Result};
use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::{info, warn};
use yellowstone_grpc_client::GeyserGrpcClient;
use yellowstone_grpc_proto::prelude::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions,
};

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
async fn main() -> Result<()> {
    // Load .env if there is one. Missing file is not an error.
    dotenvy::dotenv().ok();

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
    let (producer_result, _) = tokio::join!(producer, consumer);

    // A task that panicked or returned an error should not look like success.
    producer_result.context("producer task failed")??;

    info!("done. in the real indexer the program would keep running forever.");
    Ok(())
}

// ---------------------------------------------------------------------------
// PRODUCER -- your hand, holding the hose.
// ---------------------------------------------------------------------------
//
// Two versions of the same function:
//   * GRPC_URL set   -> the real Yellowstone gRPC stream
//   * GRPC_URL empty -> the day 0 pretend-faucet
//
// Notice both end with `tx.send(...).await`. That is the only line that
// matters. Everything else is where the transaction came from.
async fn produce(tx: mpsc::Sender<Txn>) -> Result<()> {
    match std::env::var("GRPC_URL") {
        Ok(url) if !url.trim().is_empty() => produce_grpc(tx, url).await,
        _ => {
            warn!("GRPC_URL not set -> mock mode (fake transactions)");
            produce_mock(tx).await
        }
    }
}

// ---- day 0: the pretend faucet --------------------------------------------
async fn produce_mock(tx: mpsc::Sender<Txn>) -> Result<()> {
    for i in 0..TOTAL_ITEMS {
        tx.send(Txn::fake(i)).await.context("consumer died")?;
        tokio::time::sleep(PRODUCE_EVERY).await;
    }
    Ok(())
}

// ---- day 1: the real hose -------------------------------------------------
//
// The shape is identical to produce_mock. The differences are:
//   1. the loop is `while let Some(update) = stream.next().await`
//      instead of `for i in 0..TOTAL_ITEMS` -- the network decides when to stop
//   2. there is no sleep() -- gRPC sets the pace, not us
//   3. a `?` where a bad message could appear, because the stream can error
async fn produce_grpc(tx: mpsc::Sender<Txn>, url: String) -> Result<()> {
    info!("connecting to gRPC at {url}");

    let x_token = std::env::var("GRPC_X_TOKEN").ok().filter(|t| !t.is_empty());

    let mut client = GeyserGrpcClient::build_from_shared(url)?
        .x_token(x_token)?
        .connect()
        .await
        .context("could not connect (check GRPC_URL / GRPC_X_TOKEN)")?;

    // What do we want the server to send us?
    // One filter called "all": every non-vote, successful transaction.
    let mut transactions = std::collections::HashMap::new();
    transactions.insert(
        "all".to_string(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),   // skip vote transactions: 60%+ of the chain
            failed: Some(false), // skip reverted transactions
            ..Default::default()
        },
    );

    let request = SubscribeRequest {
        transactions,
        commitment: Some(CommitmentLevel::Confirmed as i32),
        ..Default::default()
    };

    // `sink` must stay alive for as long as we read. Dropping it ends the
    // subscription -- a classic "why did my stream stop?" bug.
    let (_sink, mut stream) = client.subscribe_with_request(Some(request)).await?;

    let mut seen = 0usize;
    let started = std::time::Instant::now();

    while let Some(message) = stream.next().await {
        // Each message is a box with a label. Most boxes are not transactions
        // (slots, pings, block metadata), so we look for the one we want.
        let Some(UpdateOneof::Transaction(update)) = message?.update_oneof else {
            continue;
        };

        let Some(info) = update.transaction else { continue };

        // The signature is the transaction's ID. It's raw bytes on the wire.
        let signature = bs58::encode(&info.signature).into_string();

        info!(slot = update.slot, tx = %signature, "got a transaction");

        tx.send(Txn { slot: update.slot, signature })
            .await
            .context("consumer died")?;

        seen += 1;
        if seen >= TOTAL_ITEMS {
            break;
        }
    }

    let secs = started.elapsed().as_secs_f64().max(0.001);
    info!(
        "producer finished: {seen} real transactions in {secs:.2}s ({:.0}/s)",
        seen as f64 / secs
    );
    Ok(())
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
