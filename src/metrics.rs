//! Process counters, in the format Prometheus scrapes.
//!
//! Why hand-rolled instead of the `prometheus` crate: the exposition format is
//! four lines of text per metric, and the data structure is an `AtomicU64`.
//! A dependency would hide the two things worth understanding -- what a counter
//! is, and what a scraper does with it.
//!
//! One rule for the whole file:
//!
//!   **counters only go up. Anything that can go down is a gauge.**
//!
//! Prometheus relies on that. A "counter" that decreases breaks `rate()`, and
//! the resulting graph lies in a way nobody notices for weeks.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// `Relaxed` is enough: each counter needs to *eventually* be visible to the
/// metrics task, and nothing else. `SeqCst` would add a memory fence on every
/// message for no benefit.
const RELAXED: Ordering = Ordering::Relaxed;

// ---------------------------------------------------------------------------
// Counters -- monotonic. The `_total` suffix is a Prometheus convention.
// ---------------------------------------------------------------------------

/// Transactions accepted from the gRPC stream.
pub static TXNS_RECEIVED: AtomicU64 = AtomicU64::new(0);

/// Transfers decoded out of those transactions. One transaction can yield
/// several, or none -- so this is not `TXNS_RECEIVED * k`.
pub static TRANSFERS_DECODED: AtomicU64 = AtomicU64::new(0);

/// Rows Postgres actually created.
pub static ROWS_WRITTEN: AtomicU64 = AtomicU64::new(0);

/// Rows Postgres refused because they already existed. This is the number that
/// proves idempotency is working -- it should be non-zero after a restart.
pub static ROWS_DUPLICATE: AtomicU64 = AtomicU64::new(0);

/// Batches handed to the database (one multi-row INSERT each).
pub static BATCHES_FLUSHED: AtomicU64 = AtomicU64::new(0);

/// Failed database attempts, including the ones that succeeded on retry.
pub static DB_ERRORS: AtomicU64 = AtomicU64::new(0);

/// Transactions whose slot went *backwards*. Should be zero forever. A
/// non-zero value means reorg handling is now a real problem.
pub static SLOT_REGRESSIONS: AtomicU64 = AtomicU64::new(0);

/// Slots between consecutive updates. **This is not a gap counter.**
///
/// Our subscription is filtered (`account_include` = token programs), so slots
/// with no token activity produce no update at all. A distance of 40 is normal
/// on a quiet devnet. Real gap detection needs an unfiltered source or an RPC
/// comparison -- see docs/day6.md.
pub static SLOT_DISTANCE: AtomicU64 = AtomicU64::new(0);

/// Starts that could not replay from the checkpoint because the provider no
/// longer has those slots, and fell back to the live tip instead.
///
/// **Every increment of this counter is a historical hole.** It is the honest
/// number to watch: zero means "I resumed where I stopped", non-zero means
/// "there is a range I never saw, and it needs a backfill".
pub static RESUME_FALLBACKS: AtomicU64 = AtomicU64::new(0);

/// Batches the database refused after every retry, which were preserved on
/// disk instead of dropped.
///
/// Non-zero is not "handled": the rows are **not in Postgres**. They are in a
/// `dlq/*.jsonl` file waiting for a replay job. Treat this like an alert.
pub static DLQ_WRITTEN: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Gauges -- current values, set rather than added.
// ---------------------------------------------------------------------------

/// Transactions sitting in the bounded channel. Rising = the consumer is the
/// bottleneck, which is exactly what backpressure should look like.
pub static CHANNEL_DEPTH: AtomicU64 = AtomicU64::new(0);

/// The last slot that was durably committed (not merely received).
pub static CHECKPOINT_SLOT: AtomicU64 = AtomicU64::new(0);

/// Unix seconds of the last loop iteration.
///
/// This is the metric that fixes the day-4 `/health` blind spot: a quiet chain
/// and a wedged indexer both stop writing rows, but only one of them stops
/// ticking. Alert on `time() - indexer_heartbeat_timestamp_seconds`, not on
/// "no rows recently".
pub static HEARTBEAT_UNIX: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Helpers -- so call sites read as intent, not as atomic plumbing.
// ---------------------------------------------------------------------------

pub fn inc(counter: &AtomicU64) {
    counter.fetch_add(1, RELAXED);
}

pub fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, RELAXED);
}

pub fn set(gauge: &AtomicU64, value: u64) {
    gauge.store(value, RELAXED);
}

pub fn beat() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    set(&HEARTBEAT_UNIX, now);
}

// ---------------------------------------------------------------------------
// Exposition
// ---------------------------------------------------------------------------

fn counter(out: &mut String, name: &str, help: &str, c: &AtomicU64) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    out.push_str(help);
    out.push_str("\n# TYPE ");
    out.push_str(name);
    out.push_str(" counter\n");
    out.push_str(name);
    out.push(' ');
    out.push_str(&c.load(RELAXED).to_string());
    out.push('\n');
}

fn gauge(out: &mut String, name: &str, help: &str, value: u64) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    out.push_str(help);
    out.push_str("\n# TYPE ");
    out.push_str(name);
    out.push_str(" gauge\n");
    out.push_str(name);
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
}

/// The whole metric set as text. Called once per scrape; no locking, no I/O.
pub fn render() -> String {
    let mut out = String::with_capacity(2048);

    counter(
        &mut out,
        "indexer_transactions_received_total",
        "Transactions accepted from the gRPC stream.",
        &TXNS_RECEIVED,
    );
    counter(
        &mut out,
        "indexer_transfers_decoded_total",
        "SPL token transfers decoded from those transactions.",
        &TRANSFERS_DECODED,
    );
    counter(
        &mut out,
        "indexer_rows_written_total",
        "Rows newly created in token_transfers.",
        &ROWS_WRITTEN,
    );
    counter(
        &mut out,
        "indexer_rows_duplicate_total",
        "Rows refused by ON CONFLICT because they already existed.",
        &ROWS_DUPLICATE,
    );
    counter(
        &mut out,
        "indexer_batches_flushed_total",
        "Batches committed to Postgres.",
        &BATCHES_FLUSHED,
    );
    counter(
        &mut out,
        "indexer_db_errors_total",
        "Failed database attempts, including ones that succeeded on retry.",
        &DB_ERRORS,
    );
    counter(
        &mut out,
        "indexer_slot_regressions_total",
        "Transactions whose slot went backwards. Should be zero.",
        &SLOT_REGRESSIONS,
    );
    counter(
        &mut out,
        "indexer_slot_distance_total",
        "Slots skipped between consecutive updates. Normal on a filtered stream.",
        &SLOT_DISTANCE,
    );
    counter(
        &mut out,
        "indexer_resume_fallbacks_total",
        "Starts that could not replay from the checkpoint and began at the live tip. Each one is a historical hole.",
        &RESUME_FALLBACKS,
    );
    counter(
        &mut out,
        "indexer_dlq_written_total",
        "Batches preserved on disk after the database refused every retry. Rows are NOT in Postgres.",
        &DLQ_WRITTEN,
    );

    gauge(
        &mut out,
        "indexer_channel_depth",
        "Transactions waiting in the bounded channel.",
        CHANNEL_DEPTH.load(RELAXED),
    );
    gauge(
        &mut out,
        "indexer_checkpoint_slot",
        "Last slot durably committed.",
        CHECKPOINT_SLOT.load(RELAXED),
    );
    gauge(
        &mut out,
        "indexer_heartbeat_timestamp_seconds",
        "Unix time of the last loop iteration. Staleness means the process is stuck.",
        HEARTBEAT_UNIX.load(RELAXED),
    );

    out
}
