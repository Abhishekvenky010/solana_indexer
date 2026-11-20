//! Solana indexer
//!
//! Day 0: a bounded bucket between a fast producer and a slow consumer.
//! Day 1: the producer is a real Yellowstone gRPC stream.
//! Day 2: those bytes become domain events (this file is the wiring).
//!
//! The shape has not changed since day 0:
//!
//!   PRODUCER (gRPC) --send--> BUCKET --recv--> CONSUMER (decode + batch) --> DB
//!
//! Three modules, three jobs:
//!   domain.rs   pure types, knows nothing
//!   decoder.rs  bytes -> events, pure functions
//!   main.rs     the wiring, the only place that knows about gRPC and Postgres

mod decoder;
mod domain;

use std::time::Duration;

use anyhow::{Context, Result};
use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::{info, warn};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::prelude::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions, SubscribeUpdateTransactionInfo,
};

use crate::domain::{RawIx, TokenTransfer, Txn};

// ---------------------------------------------------------------------------
// Knobs
// ---------------------------------------------------------------------------

/// How often the mock faucet produces (day 0 behaviour, kept for offline runs).
const PRODUCE_EVERY: Duration = Duration::from_millis(2);

/// Stop after this many transactions. Training wheels: day 3 removes it.
const TOTAL_ITEMS: usize = 300;

/// The bucket. Small on purpose so backpressure is visible.
const CHANNEL_SIZE: usize = 64;

/// Flush when the pile reaches this many events...
const MAX_BATCH: usize = 100;

/// ...or when this much time passes, whichever comes first.
const FLUSH_EVERY: Duration = Duration::from_millis(500);

/// What one database write costs us (until day 3 makes it real).
const DB_WRITE_COST: Duration = Duration::from_millis(200);

// ---------------------------------------------------------------------------
// main -- wiring only
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    // rustls ships more than one crypto backend, so it refuses to guess which
    // one to use for TLS. Pick one at startup, before anything opens a socket.
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("failed to install rustls crypto provider");

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    info!("starting: gRPC -> bucket -> decode -> batch");

    let (tx, rx) = mpsc::channel::<Txn>(CHANNEL_SIZE);

    let producer = tokio::spawn(produce(tx));
    let consumer = tokio::spawn(consume(rx));

    let (producer_result, _) = tokio::join!(producer, consumer);
    producer_result.context("producer task failed")??;

    info!("done.");
    Ok(())
}

// ---------------------------------------------------------------------------
// PRODUCER -- where transactions come from
// ---------------------------------------------------------------------------

async fn produce(tx: mpsc::Sender<Txn>) -> Result<()> {
    match std::env::var("GRPC_URL") {
        Ok(url) if !url.trim().is_empty() => produce_grpc(tx, url).await,
        _ => {
            warn!("GRPC_URL not set -> mock mode (fake transactions)");
            produce_mock(tx).await
        }
    }
}

/// Offline mode. Produces fake transactions that contain a fake
/// `TransferChecked`, so the decoder and the pipeline can be exercised with no
/// network and no key.
async fn produce_mock(tx: mpsc::Sender<Txn>) -> Result<()> {
    for i in 0..TOTAL_ITEMS {
        tx.send(fake_txn(i))
            .await
            .context("consumer died")?;
        tokio::time::sleep(PRODUCE_EVERY).await;
    }
    Ok(())
}

fn fake_txn(i: usize) -> Txn {
    let amount = 1_000_000u64 * (i as u64 + 1);

    // Exactly what a real TransferChecked carries: discriminator, u64 amount,
    // u8 decimals.
    let mut data = vec![decoder::IX_TRANSFER_CHECKED];
    data.extend_from_slice(&amount.to_le_bytes());
    data.push(6);

    Txn {
        slot: 100 + (i as u64 / 3),
        signature: format!("sig{:05}", i),
        instructions: vec![RawIx {
            program_id: decoder::SPL_TOKEN.to_string(),
            accounts: vec![
                format!("SourceTokenAccount{}", i),
                format!("Mint{}", i % 7),
                format!("DestTokenAccount{}", i),
                format!("Wallet{}", i % 13),
            ],
            data,
        }],
    }
}

/// The real hose.
async fn produce_grpc(tx: mpsc::Sender<Txn>, url: String) -> Result<()> {
    info!("connecting to gRPC at {url}");

    let x_token = std::env::var("GRPC_X_TOKEN").ok().filter(|t| !t.is_empty());

    let mut builder = GeyserGrpcClient::build_from_shared(url.clone())?.x_token(x_token)?;

    // An https:// URL needs TLS explicitly enabled, and it needs root
    // certificates to verify the server. Without this line the client tries to
    // speak plaintext to port 443 and fails with
    // "Connecting to HTTPS without TLS enabled".
    if url.starts_with("https://") {
        builder = builder.tls_config(ClientTlsConfig::new().with_enabled_roots())?;
    }

    let mut client = builder
        .connect()
        .await
        .context("could not connect (check GRPC_URL / GRPC_X_TOKEN)")?;

    // Ask the server for transactions that touch either token program.
    // `account_include` is an OR list: match any of these accounts.
    // Filtering here means we never pay to receive or deserialize the rest of
    // the chain -- the cheapest work is the work you never receive.
    let mut transactions = std::collections::HashMap::new();
    transactions.insert(
        "token-programs".to_string(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            account_include: vec![
                decoder::SPL_TOKEN.to_string(),
                decoder::TOKEN_2022.to_string(),
            ],
            ..Default::default()
        },
    );

    let request = SubscribeRequest {
        transactions,
        commitment: Some(CommitmentLevel::Confirmed as i32),
        ..Default::default()
    };

    // `_sink` keeps the subscription open. Dropping it closes the stream.
    let (_sink, mut stream) = client.subscribe_with_request(Some(request)).await?;

    let mut seen = 0usize;
    let started = std::time::Instant::now();

    while let Some(message) = stream.next().await {
        let Some(UpdateOneof::Transaction(update)) = message?.update_oneof else {
            continue;
        };
        let Some(info) = update.transaction else { continue };

        let signature = bs58::encode(&info.signature).into_string();
        let instructions = extract_instructions(&info);

        tx.send(Txn {
            slot: update.slot,
            signature,
            instructions,
        })
        .await
        .context("consumer died")?;

        seen += 1;
        if seen >= TOTAL_ITEMS {
            break;
        }
    }

    let secs = started.elapsed().as_secs_f64().max(0.001);
    info!(
        "producer finished: {seen} transactions in {secs:.2}s ({:.0}/s)",
        seen as f64 / secs
    );
    Ok(())
}

/// Turn the wire format into our own `RawIx` list.
///
/// This is the one function that knows three things nobody else should:
/// protobuf, base58, and how versioned transactions hide accounts.
fn extract_instructions(info: &SubscribeUpdateTransactionInfo) -> Vec<RawIx> {
    let Some(tx) = &info.transaction else {
        return Vec::new();
    };
    let Some(message) = &tx.message else {
        return Vec::new();
    };

    // The account list has two parts. Static keys come from the message;
    // v0 transactions put the rest in lookup tables, and the provider hands
    // them back in `meta.loaded_*`. The runtime concatenates them in exactly
    // this order, so an index in an instruction points into this combined list.
    //
    // Forget this and every account after the static ones is off by N --
    // silently, with plausible-looking base58 strings.
    let mut keys: Vec<Vec<u8>> = message.account_keys.clone();
    if let Some(meta) = &info.meta {
        keys.extend(meta.loaded_writable_addresses.iter().cloned());
        keys.extend(meta.loaded_readonly_addresses.iter().cloned());
    }

    let key_at = |i: usize| keys.get(i).map(|k| bs58::encode(k).into_string());

    message
        .instructions
        .iter()
        .filter_map(|ix| {
            let program_id = key_at(ix.program_id_index as usize)?;
            let accounts = ix
                .accounts
                .iter()
                .filter_map(|&i| key_at(i as usize))
                .collect();

            Some(RawIx {
                program_id,
                accounts,
                data: ix.data.clone(),
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// CONSUMER -- decode, then batch
// ---------------------------------------------------------------------------

async fn consume(mut rx: mpsc::Receiver<Txn>) {
    let mut batch: Vec<TokenTransfer> = Vec::with_capacity(MAX_BATCH);
    let mut total_txns = 0usize;
    let mut total_events = 0usize;
    let mut last_slot = 0u64; // the checkpoint

    let mut ticker = tokio::time::interval(FLUSH_EVERY);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    loop {
        tokio::select! {
            maybe = rx.recv() => {
                match maybe {
                    Some(txn) => {
                        total_txns += 1;
                        last_slot = txn.slot;

                        // Decode. Most instructions are not ours; that's normal.
                        let events = decoder::decode(&txn);
                        total_events += events.len();

                        if !events.is_empty() {
                            batch.extend(events);
                            if batch.len() >= MAX_BATCH {
                                write_batch(&mut batch).await;
                            }
                        }
                    }
                    None => {
                        write_batch(&mut batch).await;
                        break;
                    }
                }
            }

            _ = ticker.tick() => {
                if !batch.is_empty() {
                    write_batch(&mut batch).await;
                }
            }
        }
    }

    info!(
        "consumer finished: {total_txns} txns in, {total_events} transfers decoded, \
         {} kept, checkpoint = slot {last_slot}",
        total_events
    );
}

/// Persist a batch. Day 3 replaces the sleep with sqlx.
async fn write_batch(batch: &mut Vec<TokenTransfer>) -> usize {
    if batch.is_empty() {
        return 0;
    }

    let n = batch.len();
    let sample = &batch[0];

    info!(
        "writing {n} transfers | mint={} amount={} from={}",
        sample.mint.as_deref().unwrap_or("?"),
        sample.amount,
        sample.from
    );

    tokio::time::sleep(DB_WRITE_COST).await;

    batch.clear();
    n
}
