//! Solana indexer
//!
//! Day 0: a bounded bucket between a fast producer and a slow consumer.
//! Day 1: the producer is a real Yellowstone gRPC stream.
//! Day 2: those bytes become domain events (this file is the wiring).
//! Day 3: events are persisted, and a restart resumes from the checkpoint.
//!
//! The shape has not changed since day 0:
//!
//!   PRODUCER (gRPC) --send--> BUCKET --recv--> CONSUMER (decode + batch) --> DB
//!
//! Four modules, four jobs:
//!   domain.rs   pure types, knows nothing, imports nothing
//!   decoder.rs  bytes -> events, pure functions over domain
//!   store.rs    events -> SQL, the only file that knows Postgres exists
//!   main.rs     the wiring: gRPC in, Postgres out

// The modules live in the library crate (`src/lib.rs`) so that `bin/api.rs` can
// use them too. A binary cannot import from another binary.
use solana_indexer::{decoder, metrics, store};

use std::time::Duration;

use anyhow::{Context, Result};
use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::prelude::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions, SubscribeUpdateTransactionInfo,
};

use sqlx::PgPool;

use solana_indexer::domain::{RawIx, TokenTransfer, Txn};

// ---------------------------------------------------------------------------
// Knobs
// ---------------------------------------------------------------------------

/// How often the mock faucet produces (day 0 behaviour, kept for offline runs).
const PRODUCE_EVERY: Duration = Duration::from_millis(2);

/// How many fake transactions mock mode produces.
const MOCK_ITEMS: usize = 300;

/// The bucket. Small on purpose so backpressure is visible.
const CHANNEL_SIZE: usize = 64;

/// Flush when the pile reaches this many events...
const MAX_BATCH: usize = 100;

/// ...or when this much time passes, whichever comes first.
const FLUSH_EVERY: Duration = Duration::from_millis(500);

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
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    info!("starting: gRPC -> bucket -> decode -> Postgres");

    // Connect first, before we start reading the chain. If the database is
    // unreachable we want to find out now, not after buffering 64 events.
    let database_url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set")?;

    // Mock mode exists to work offline on decoding. Writing its fake rows to the
    // real database would pollute it and -- worse -- move the checkpoint
    // backwards to a fabricated slot. So: no gRPC, no database.
    let live = std::env::var("GRPC_URL")
        .map(|u| !u.trim().is_empty())
        .unwrap_or(false);

    let pool = if live {
        Some(store::connect(&database_url).await?)
    } else {
        warn!("mock mode: transfers are fake and will NOT be persisted");
        None
    };

    // The payoff of the checkpoint: a restart resumes where the last committed
    // batch left off, instead of starting from the live tip and losing the gap.
    let checkpoint = match &pool {
        Some(p) => store::load_checkpoint(p).await?,
        None => 0,
    };
    if checkpoint > 0 {
        info!("resuming from slot {checkpoint}");
    } else {
        info!("no checkpoint yet -> starting at the live tip");
    }

    let (tx, rx) = mpsc::channel::<Txn>(CHANNEL_SIZE);

    // Scraping is a separate concern with a separate failure mode: if the
    // metrics server cannot bind, the indexer should still index.
    let metrics_addr =
        std::env::var("METRICS_ADDR").unwrap_or_else(|_| "127.0.0.1:9091".to_string());
    tokio::spawn(async move {
        if let Err(e) = serve_metrics(&metrics_addr).await {
            warn!("metrics server stopped: {e}");
        }
    });

    let producer = tokio::spawn(produce(tx, checkpoint));
    let consumer = tokio::spawn(consume(rx, pool));

    let (producer_result, consumer_result) = tokio::join!(producer, consumer);

    // A failure anywhere must not look like a clean exit. systemd restarts us,
    // and the checkpoint means the restart loses nothing.
    producer_result.context("producer task panicked")??;
    consumer_result.context("consumer task panicked")??;

    info!("done.");
    Ok(())
}

// ---------------------------------------------------------------------------
// PRODUCER -- where transactions come from
// ---------------------------------------------------------------------------

async fn produce(tx: mpsc::Sender<Txn>, from_slot: u64) -> Result<()> {
    match std::env::var("GRPC_URL") {
        Ok(url) if !url.trim().is_empty() => produce_grpc(tx, url, from_slot).await,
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
    for i in 0..MOCK_ITEMS {
        tx.send(fake_txn(i)).await.context("consumer died")?;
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

/// Is this "your checkpoint is older than our retention window"?
///
/// The provider reports this as a gRPC status code with a human message, not a
/// typed variant we can match on. String matching is brittle, so the check is
/// deliberately narrow: both the code and the phrase must appear. Anything
/// else is treated as a real error and is *not* silently papered over by
/// jumping to the live tip.
fn is_slot_too_old(err: &impl std::fmt::Display) -> bool {
    let msg = err.to_string().to_lowercase();
    msg.contains("older than the oldest available slot")
        || (msg.contains("out of range") && msg.contains("slot"))
}

/// The real hose.
async fn produce_grpc(tx: mpsc::Sender<Txn>, url: String, from_slot: u64) -> Result<()> {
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
        // Resume slightly behind the checkpoint rather than exactly on it.
        // Re-reading a slot is free (idempotent writes); missing one is not.
        from_slot: (from_slot > 0).then_some(from_slot.saturating_sub(1)),
        ..Default::default()
    };

    // A checkpoint can be older than the provider's retention window (Helius
    // keeps a limited history, and a week of downtime is enough to fall out of
    // it). Crashing on that means a crash loop: the checkpoint never moves, so
    // every restart repeats the same failure.
    //
    // The catch: the "slot too old" error can surface either when subscribing
    // *or* on the first stream poll -- the subscribe call alone is not proof
    // that the replay is possible. So the reconnect loop wraps both, and each
    // retry keeps the same `from` slot until the provider accepts it.
    //
    // Falling back to the live tip is the lesser evil, but it must be *loud*:
    // it silently creates a hole, so it gets a warning and a counter.
    let mut from = request.from_slot;
    let mut seen = 0usize;
    let started = std::time::Instant::now();

    loop {
        let mut req = request.clone();
        req.from_slot = from;

        let (sink, mut stream) = match client.subscribe_with_request(Some(req)).await {
            Ok(pair) => pair,

            Err(e) if from.is_some() && is_slot_too_old(&e) => {
                warn_resume_fallback(from.unwrap());
                from = None;
                continue;
            }

            Err(e) => return Err(e).context("could not subscribe"),
        };

        if let Some(slot) = from {
            info!("replaying from slot {slot}");
        }

        let mut reconnect = false;

        while let Some(message) = stream.next().await {
            let message = match message {
                Ok(m) => m,

                // The replay window closed between subscribe and first poll.
                // Same recovery as above: live tip, loudly.
                Err(e) if from.is_some() && is_slot_too_old(&e) => {
                    warn_resume_fallback(from.unwrap());
                    from = None;
                    reconnect = true;
                    break;
                }

                Err(e) => return Err(e).context("stream error"),
            };

            let Some(UpdateOneof::Transaction(update)) = message.update_oneof else {
                continue;
            };
            let Some(info) = update.transaction else {
                continue;
            };

            let signature = bs58::encode(&info.signature).into_string();
            let instructions = extract_instructions(&info);

            tx.send(Txn {
                slot: update.slot,
                signature,
                instructions,
            })
            .await
            .context("consumer died")?;

            metrics::inc(&metrics::TXNS_RECEIVED);
            // Available capacity falls as the bucket fills. Depth is the number
            // that rises when the consumer is the bottleneck.
            metrics::set(
                &metrics::CHANNEL_DEPTH,
                (tx.max_capacity() - tx.capacity()) as u64,
            );

            seen += 1;

            // Training wheels are gone: by default this runs until you stop it.
            // For tests, MAX_TXNS=500 makes it exit after 500 transactions.
            if let Some(limit) = max_txns() {
                if seen >= limit {
                    break;
                }
            }
        }

        // Explicit drop: the subscription must end before a reconnect.
        drop(sink);

        if !reconnect {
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

/// Announce a fallback to the live tip. Every call is a hole in the record.
fn warn_resume_fallback(slot: u64) {
    metrics::inc(&metrics::RESUME_FALLBACKS);
    warn!(
        "provider no longer has slot {slot} -- falling back to the live tip. \
         The range from that slot to now was never indexed and needs a backfill."
    );
}

/// Optional cap for test runs: `MAX_TXNS=500`. Unset or 0 = run forever.
fn max_txns() -> Option<usize> {
    std::env::var("MAX_TXNS")
        .ok()?
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0)
}

/// Fault injection: `FORCE_DLQ=1` makes every database write fail.
///
/// The DLQ path is the one piece of code you can never reach on purpose, so it
/// rots. This flag lets you rehearse it -- retries, backoff, the file, the
/// metric -- without taking Postgres down. Never set it in production.
fn force_dlq() -> bool {
    std::env::var("FORCE_DLQ").is_ok_and(|v| v == "1")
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
// CONSUMER -- decode, batch, persist
// ---------------------------------------------------------------------------

async fn consume(mut rx: mpsc::Receiver<Txn>, pool: Option<PgPool>) -> Result<()> {
    let mut batch: Vec<TokenTransfer> = Vec::with_capacity(MAX_BATCH);
    let mut total_txns = 0usize;
    let mut total_events = 0usize;
    let mut total_written = 0usize;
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

                        // Slot bookkeeping. Two different questions:
                        //   backwards  -> a real anomaly (reorg, duplicate)
                        //   forwards   -> usually just a quiet slot on a
                        //                 filtered stream, so it is a
                        //                 distance, not a gap
                        if last_slot > 0 {
                            if txn.slot < last_slot {
                                metrics::inc(&metrics::SLOT_REGRESSIONS);
                                warn!("slot went backwards: {} -> {}", last_slot, txn.slot);
                            } else if txn.slot > last_slot + 1 {
                                metrics::add(&metrics::SLOT_DISTANCE, txn.slot - last_slot - 1);
                            }
                        }
                        last_slot = txn.slot;

                        let events = decoder::decode(&txn);
                        metrics::add(&metrics::TRANSFERS_DECODED, events.len() as u64);
                        total_events += events.len();

                        if !events.is_empty() {
                            batch.extend(events);
                            if batch.len() >= MAX_BATCH {
                                total_written += flush(pool.as_ref(), &mut batch, last_slot).await?;
                            }
                        }
                    }
                    None => {
                        total_written += flush(pool.as_ref(), &mut batch, last_slot).await?;
                        break;
                    }
                }
            }

            _ = ticker.tick() => {
                // The heartbeat fires on the timer, not on data. That is the
                // whole point: it distinguishes "the chain is quiet" from
                // "this process is stuck", which no row-count metric can.
                metrics::beat();

                if !batch.is_empty() {
                    total_written += flush(pool.as_ref(), &mut batch, last_slot).await?;
                }
            }
        }
    }

    info!(
        "consumer finished: {total_txns} txns in, {total_events} transfers decoded, \
         {total_written} rows written, checkpoint = slot {last_slot}"
    );
    Ok(())
}

/// Hand the batch to Postgres.
///
/// If every retry fails, the batch is written to a dead-letter file and the
/// checkpoint still advances -- because the rows are now durable *on disk*.
/// They are not in Postgres, and `indexer_dlq_written_total` says so; a replay
/// job owns the rest. The only case that stops the process is when the disk
/// also refuses, because then there is nowhere left to put the data.
async fn flush(
    pool: Option<&PgPool>,
    batch: &mut Vec<TokenTransfer>,
    last_slot: u64,
) -> Result<usize> {
    if batch.is_empty() {
        return Ok(0);
    }

    let n = batch.len();

    let Some(pool) = pool else {
        info!("(mock) would write {n} transfers, slot {last_slot}");
        batch.clear();
        return Ok(0);
    };

    let inserted = match save_with_retry(pool, batch, last_slot).await {
        Ok(n) => n,

        Err(e) => {
            let path = write_dlq(batch, last_slot).with_context(|| {
                format!(
                    "database refused the batch AND the dlq write failed; {n} rows at \
                     slot {last_slot} are still only in memory -- stopping rather than \
                     dropping them"
                )
            })?;

            // The rows are on disk now, so the checkpoint may move. If this
            // fails the database is truly unreachable: stop, leaving the DLQ
            // file behind and the checkpoint where it was, so a restart either
            // re-fetches the slots or the replay tool inserts them.
            store::set_checkpoint(pool, last_slot)
                .await
                .with_context(|| {
                    format!(
                        "{n} rows at slot {last_slot} are safe in {}, but the checkpoint \
                         could not be advanced -- stopping",
                        path.display()
                    )
                })?;

            metrics::inc(&metrics::DLQ_WRITTEN);
            metrics::set(&metrics::CHECKPOINT_SLOT, last_slot);
            error!(
                "database refused {n} rows at slot {last_slot} after retries ({e:#}); \
                 preserved them in {} -- they are NOT in Postgres until replayed",
                path.display()
            );

            batch.clear();
            return Ok(0);
        }
    };

    let duplicates = n.saturating_sub(inserted as usize);

    metrics::inc(&metrics::BATCHES_FLUSHED);
    metrics::add(&metrics::ROWS_WRITTEN, inserted);
    metrics::add(&metrics::ROWS_DUPLICATE, duplicates as u64);
    // Only now is `last_slot` durable, so only now does the gauge move.
    metrics::set(&metrics::CHECKPOINT_SLOT, last_slot);

    info!("batch: {n} transfers -> {inserted} new, {duplicates} duplicate, slot {last_slot}");

    batch.clear();
    Ok(inserted as usize)
}

/// Render a batch as JSON Lines -- one self-contained object per row.
///
/// `amount` is a string, for the same reason it is a string in the API: a
/// `u64` above 2^53 loses precision the moment any JavaScript tool touches it.
/// A pure function so the format can be tested without a database or a disk.
fn render_dlq(batch: &[TokenTransfer]) -> String {
    let mut out = String::new();
    for t in batch {
        let line = serde_json::json!({
            "slot": t.slot,
            "signature": t.signature,
            "ix_index": t.ix_index,
            "program": t.program,
            "mint": t.mint,
            "from": t.from,
            "to": t.to,
            "authority": t.authority,
            "amount": t.amount.to_string(),
            "decimals": t.decimals,
        });
        out.push_str(&line.to_string());
        out.push('\n');
    }
    out
}

/// Persist a refused batch under `dlq/`. The filename carries the slot and a
/// Unix timestamp so a retry never overwrites an earlier file.
fn write_dlq(batch: &[TokenTransfer], last_slot: u64) -> Result<std::path::PathBuf> {
    let dir = std::path::Path::new("dlq");
    std::fs::create_dir_all(dir).context("could not create dlq directory")?;

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let path = dir.join(format!("batch-{last_slot}-{stamp}.jsonl"));

    std::fs::write(&path, render_dlq(batch)).context("could not write dlq file")?;
    Ok(path)
}

/// How many times a batch is offered to the database before we give up.
const MAX_ATTEMPTS: u32 = 3;

/// Retry a failed batch a few times, then stop.
///
/// **This is only safe because the write is idempotent.** Retrying a plain
/// INSERT after a timeout could insert twice; here the second attempt hits
/// `on conflict (signature, ix_index) do nothing` and reports 0 new rows. The
/// transaction that timed out may even have committed -- and the retry still
/// produces the right answer, which is the whole payoff of day 3.
///
/// Three attempts with 200ms/400ms backoff: enough for a dropped connection or
/// a Neon compute waking up, not enough to hide a broken database behind a
/// growing queue of stuck batches.
async fn save_with_retry(pool: &PgPool, batch: &[TokenTransfer], last_slot: u64) -> Result<u64> {
    let mut backoff = Duration::from_millis(200);
    let mut attempt = 0;

    loop {
        attempt += 1;

        let result = if force_dlq() {
            Err(anyhow::anyhow!("FORCE_DLQ=1: injected database failure"))
        } else {
            store::save_batch(pool, batch, last_slot).await
        };

        match result {
            Ok(inserted) => return Ok(inserted),

            Err(e) => {
                metrics::inc(&metrics::DB_ERRORS);

                if attempt >= MAX_ATTEMPTS {
                    return Err(e).with_context(|| {
                        format!(
                            "batch write failed {MAX_ATTEMPTS} times; stopping instead of \
                             dropping {} rows (checkpoint is still at slot {last_slot})",
                            batch.len()
                        )
                    });
                }

                warn!("batch write failed (attempt {attempt}/{MAX_ATTEMPTS}): {e}");
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
        }
    }
}

/// A tiny HTTP server whose only job is to be scraped.
///
/// It lives in the indexer, not in the API, because the counters are in *this*
/// process's memory. Two processes cannot share an `AtomicU64`, and shipping
/// them over a network to the API would be more moving parts than a second
/// listener.
async fn serve_metrics(addr: &str) -> Result<()> {
    let app = axum::Router::new().route(
        "/metrics",
        axum::routing::get(|| async { metrics::render() }),
    );

    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("metrics on http://{addr}/metrics");

    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transfer(signature: &str, ix_index: u16, amount: u64) -> TokenTransfer {
        TokenTransfer {
            slot: 42,
            signature: signature.to_string(),
            ix_index,
            program: decoder::SPL_TOKEN.to_string(),
            mint: Some("Mint111".to_string()),
            from: "From111".to_string(),
            to: "To111".to_string(),
            authority: "Auth111".to_string(),
            amount,
            decimals: Some(6),
        }
    }

    #[test]
    fn dlq_is_one_json_object_per_line() {
        let batch = vec![transfer("sig-a", 0, 1), transfer("sig-b", 3, 2)];
        let rendered = render_dlq(&batch);

        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 2, "one line per row");

        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["signature"], "sig-a");
        assert_eq!(first["ix_index"], 0);
        // Amount is a string so it survives JavaScript intact.
        assert_eq!(first["amount"], "1");
        assert!(first["amount"].is_string());
        assert_eq!(first["mint"], "Mint111");

        let second: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(second["ix_index"], 3);
    }

    #[test]
    fn dlq_amount_is_exact_above_two_to_the_53() {
        // 2^60: fine as a JSON number in Rust, silently wrong in JS.
        let big = 1u64 << 60;
        let rendered = render_dlq(&[transfer("sig-big", 0, big)]);
        let v: serde_json::Value = serde_json::from_str(rendered.trim()).unwrap();
        assert_eq!(v["amount"], big.to_string());
    }
}
