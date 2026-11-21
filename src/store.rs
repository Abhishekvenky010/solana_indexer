//! Storage adapter -- the only file in the project that knows SQL exists.
//!
//! Same rule as the producer: this is the edge of the system. `domain.rs` has
//! never heard of Postgres and should stay that way.
//!
//! Two functions matter:
//!   * `save_batch`  writes rows + checkpoint in ONE transaction
//!   * `load_checkpoint` reads where to resume from

use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, QueryBuilder};
use sqlx::types::BigDecimal;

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

    let mut qb = QueryBuilder::new(
        "insert into token_transfers \
         (signature, ix_index, slot, program, mint, source, destination, authority, amount, decimals) ",
    );

    // One multi-row INSERT for the whole batch: 100 rows in one round trip
    // instead of 100. This is most of the performance of the whole indexer.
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

    let inserted = qb.build().execute(&mut *tx).await?.rows_affected();

    // The checkpoint describes exactly what was just inserted, so it lives or
    // dies with it.
    sqlx::query(
        "update indexer_state set last_slot = $1, updated_at = now() where id = 1",
    )
    .bind(last_slot as i64)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(inserted)
}
