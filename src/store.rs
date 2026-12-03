//! Storage adapter -- the only file in the project that knows SQL exists.
//!
//! Same rule as the producer: this is the edge of the system. `domain.rs` has
//! never heard of Postgres and should stay that way.
//!
//! Four functions matter:
//!   * `save_batch`        writes rows + checkpoint in ONE transaction
//!   * `insert_transfers`  writes rows only (DLQ replay; never moves the checkpoint)
//!   * `set_checkpoint`    moves the checkpoint alone (after a DLQ write)
//!   * `load_checkpoint`   reads where to resume from

use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::postgres::PgPoolOptions;
use sqlx::types::BigDecimal;
use sqlx::{PgPool, QueryBuilder};

use crate::domain::TokenTransfer;

/// Open a small connection pool.
///
/// Five connections is deliberate: a single writer with big batches does not
/// need many, and serverless Postgres charges for them. More connections is not
/// more throughput once the writer is the bottleneck.
pub async fn connect(url: &str) -> Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(10))
        .connect(url)
        .await
        .context("could not connect to Postgres (check DATABASE_URL)")
}

/// Where did we get to last time? 0 means "never run".
pub async fn load_checkpoint(pool: &PgPool) -> Result<u64> {
    let slot: i64 = sqlx::query_scalar("select last_slot from indexer_state where id = 1")
        .fetch_one(pool)
        .await
        .context("could not read indexer_state")?;

    Ok(slot.max(0) as u64)
}

/// Write a batch and advance the checkpoint.
///
/// **Both statements are inside one transaction.** Two separate writes would
/// leave a window where a crash moves the checkpoint past rows that never
/// landed -- a permanent, silent hole. One commit means both or neither.
///
/// Returns how many rows were actually new. If that is less than `batch.len()`,
/// some were duplicates that `on conflict do nothing` discarded -- which is
/// exactly what makes replaying after a crash safe.
pub async fn save_batch(pool: &PgPool, batch: &[TokenTransfer], last_slot: u64) -> Result<u64> {
    let mut tx = pool.begin().await?;

    let inserted = insert_rows(&mut tx, batch).await?;

    // The checkpoint describes exactly what was just inserted, so it lives or
    // dies with it.
    sqlx::query("update indexer_state set last_slot = $1, updated_at = now() where id = 1")
        .bind(last_slot as i64)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(inserted)
}

/// Insert rows and leave the checkpoint untouched.
///
/// Used by the DLQ replay tool. Replaying an old batch must never drag the
/// live checkpoint backwards, so this deliberately omits the `indexer_state`
/// update that `save_batch` does. Same idempotency guarantee: a row that
/// already exists is skipped.
pub async fn insert_transfers(pool: &PgPool, batch: &[TokenTransfer]) -> Result<u64> {
    let mut tx = pool.begin().await?;
    let inserted = insert_rows(&mut tx, batch).await?;
    tx.commit().await?;
    Ok(inserted)
}

/// Move the checkpoint forward on its own.
///
/// Used only after a batch has been safely written to a dead-letter file: the
/// rows are durable on disk, so the checkpoint may advance even though they are
/// not in Postgres yet. If this call fails (the database is genuinely down),
/// the caller stops -- the DLQ file is already on disk, so nothing is lost.
pub async fn set_checkpoint(pool: &PgPool, last_slot: u64) -> Result<()> {
    sqlx::query("update indexer_state set last_slot = $1, updated_at = now() where id = 1")
        .bind(last_slot as i64)
        .execute(pool)
        .await
        .context("could not advance checkpoint")?;

    Ok(())
}

/// The multi-row INSERT itself, shared by both entry points above.
///
/// One statement for the whole batch: 100 rows in one round trip instead of
/// 100. This is most of the performance of the whole indexer.
async fn insert_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    batch: &[TokenTransfer],
) -> Result<u64> {
    let mut qb = QueryBuilder::new(
        "insert into token_transfers \
         (signature, ix_index, slot, program, mint, source, destination, authority, amount, decimals) ",
    );

    qb.push_values(batch, |mut b, t| {
        b.push_bind(&t.signature)
            .push_bind(t.ix_index as i32)
            .push_bind(t.slot as i64)
            .push_bind(&t.program)
            .push_bind(t.mint.as_deref()) // Option<&str> -> NULL when absent
            .push_bind(&t.from)
            .push_bind(&t.to)
            .push_bind(&t.authority)
            // numeric(30,0), because u64 is bigger than bigint can hold
            .push_bind(BigDecimal::from(t.amount))
            .push_bind(t.decimals.map(|d| d as i16));
    });

    qb.push(" on conflict (signature, ix_index) do nothing");

    Ok(qb.build().execute(&mut **tx).await?.rows_affected())
}
