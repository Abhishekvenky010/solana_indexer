//! The read path: a small HTTP API over the tables the indexer writes.
//!
//! This is a **separate process** (`cargo run --bin api`), not a task inside
//! the indexer. Two reasons:
//!
//!   1. A slow or wedged query must never be able to stall ingestion.
//!   2. They have different restart and shutdown profiles. The indexer stops
//!      and resumes from a checkpoint; the API just stops.
//!
//! Run it:
//!     cargo run --bin api
//! and in another shell:
//!     curl -s localhost:8080/health | jq
//!
//! Where the SQL lives: `store.rs` owns the **write** schema -- the shape of
//! ingestion, the checkpoint, the transaction. The *read* queries live here,
//! because their form is dictated by HTTP: filters, cursors, limits, ordering.
//! They are read-only and they return rows that exist only to be serialised.
//!
//! The invariant is narrower but real: **nothing in this file may INSERT,
//! UPDATE or DELETE.** The moment it does, the API and the indexer start
//! disagreeing about who owns the checkpoint.

use std::time::{Duration, Instant};

use anyhow::Context;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let database_url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set")?;

    // A second pool, not the indexer's. Separate processes cannot share one,
    // and each needs its own budget of connections.
    let pool = solana_indexer::store::connect(&database_url).await?;

    // Bind to loopback by default. `0.0.0.0` would publish this table to the
    // whole internet the moment the VPS has a public IP.
    let addr = std::env::var("API_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());

    let state = AppState {
        pool,
        started_at: Instant::now(),
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/stats", get(stats))
        .route("/transfers", get(transfers))
        // axum 0.8 syntax: `{name}`, not `:name` (that was 0.7 and is now gone)
        .route("/transfers/{signature}", get(transfers_by_signature))
        .with_state(state);

    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("api listening on http://{addr}");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("ctrl-c: draining in-flight requests");
}

// ---------------------------------------------------------------------------
// Shared state and errors
// ---------------------------------------------------------------------------

/// Everything a handler may touch. `Clone` is required: axum hands each
/// request its own copy. Both fields are cheap to clone (the pool is an `Arc`
/// internally, `Instant` is a plain value).
#[derive(Clone)]
struct AppState {
    pool: PgPool,
    started_at: Instant,
}

/// One error type for the whole API, mapped to an HTTP status in exactly one
/// place. Handlers return `Result<Json<T>, ApiError>` and never touch a status
/// code themselves.
#[derive(Debug)]
enum ApiError {
    /// The database is unreachable or timed out -> 503. Retryable.
    Unavailable(&'static str),
    /// We answered, but the thing you asked for does not exist -> 404.
    NotFound(&'static str),
    /// Anything else -> 500. The details go to the log, not to the client.
    Internal(sqlx::Error),
}

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        ApiError::Internal(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            ApiError::Unavailable(m) => (StatusCode::SERVICE_UNAVAILABLE, m.to_string()),
            ApiError::NotFound(m) => (StatusCode::NOT_FOUND, m.to_string()),
            ApiError::Internal(e) => {
                // Log the real error, return a generic one. A database error
                // string can leak table names, hostnames and query fragments.
                tracing::error!("database error: {e}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error".to_string(),
                )
            }
        };

        (status, Json(serde_json::json!({ "error": message }))).into_response()
    }
}

// ---------------------------------------------------------------------------
// GET /health -- WORKED EXAMPLE. Read this one, then copy the pattern.
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct Health {
    ok: bool,
    /// `last_slot` from indexer_state: how far the indexer has committed.
    last_slot: i64,
    /// Seconds since that checkpoint was written. This is NOT chain lag --
    /// knowing the real lag needs an RPC call for the current tip.
    staleness_seconds: f64,
    uptime_seconds: u64,
}

async fn health(State(state): State<AppState>) -> Result<Json<Health>, ApiError> {
    // The cheapest possible question: "are you there?".
    //
    // The timeout is the important part. A *hung* database is not a healthy
    // database, and without a timeout the health check would hang too -- so the
    // load balancer would decide we're dead by timing out on us. Same verdict,
    // much later, and with no log line explaining why.
    let ping = tokio::time::timeout(
        Duration::from_secs(2),
        sqlx::query_scalar::<_, i32>("select 1").fetch_one(&state.pool),
    )
    .await;

    match ping {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => return Err(ApiError::Internal(e)),
        Err(_) => return Err(ApiError::Unavailable("database timed out")),
    }

    // Two columns, one row. `query_as` with a tuple needs no struct.
    let (last_slot, staleness_seconds): (i64, f64) = sqlx::query_as(
        "select last_slot,
                extract(epoch from (now() - updated_at))::float8
           from indexer_state
          where id = 1",
    )
    .fetch_one(&state.pool)
    .await?;

    Ok(Json(Health {
        ok: true,
        last_slot,
        staleness_seconds,
        uptime_seconds: state.started_at.elapsed().as_secs(),
    }))
}

// ---------------------------------------------------------------------------
// GET /stats -- how much data, how fresh
// ---------------------------------------------------------------------------

#[derive(Serialize, sqlx::FromRow)]
struct Stats {
    rows: i64,
    signatures: i64,
    mints: i64,
    min_slot: Option<i64>,
    max_slot: Option<i64>,
    last_hour: i64,
    /// Not part of the aggregate query; filled from `indexer_state`.
    #[sqlx(skip)]
    checkpoint: i64,
}

async fn stats(State(state): State<AppState>) -> Result<Json<Stats>, ApiError> {
    // One query, seven aggregates, one round trip. `count(*)` on a table this
    // size is a sequential scan -- fine at ten thousand rows, not at ten
    // million. Day 7 replaces the counts with a rollup table if it matters.
    //
    // `#[sqlx(skip)]` on `checkpoint` means FromRow fills it with Default (0);
    // we set it from the second query below.
    let mut s: Stats = sqlx::query_as(
        "select count(*)                                    as rows,
                count(distinct signature)                   as signatures,
                count(distinct mint)                        as mints,
                min(slot)                                   as min_slot,
                max(slot)                                   as max_slot,
                count(*) filter (where inserted_at
                                   > now() - interval '1 hour') as last_hour
           from token_transfers",
    )
    .fetch_one(&state.pool)
    .await?;

    s.checkpoint =
        sqlx::query_scalar::<_, i64>("select last_slot from indexer_state where id = 1")
            .fetch_one(&state.pool)
            .await?;

    Ok(Json(s))
}

// ---------------------------------------------------------------------------
// GET /transfers -- the feed (the one to understand)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct TransfersQuery {
    mint: Option<String>,
    authority: Option<String>,
    limit: Option<i64>,
    /// Keyset cursor. All three together identify one row; a client passes the
    /// last row it received to get the next page.
    before_slot: Option<i64>,
    before_signature: Option<String>,
    before_ix_index: Option<i32>,
}

/// One row, shaped for JSON.
#[derive(Debug, Serialize, sqlx::FromRow)]
struct Transfer {
    signature: String,
    ix_index: i32,
    slot: i64,
    program: String,
    mint: Option<String>,
    source: String,
    destination: String,
    authority: String,
    /// `numeric` deliberately comes back as a **string**.
    /// JSON numbers are IEEE-754 doubles in every browser and in JS; anything
    /// above 2^53 (~9.007e15) is silently rounded. A u64 token amount blows
    /// straight through that. Send the digits, let the client parse them.
    amount: String,
    decimals: Option<i16>,
}

/// Clamp a client-supplied page size.
///
/// Pure, so it can be tested without a database -- and `?limit=0` (which would
/// return an empty page forever) and `?limit=10000000` (which would let a
/// stranger cost you money) are both real requests, not hypotheticals.
fn clamp_limit(n: Option<i64>) -> i64 {
    n.unwrap_or(50).clamp(1, 200)
}

async fn transfers(
    State(state): State<AppState>,
    Query(q): Query<TransfersQuery>,
) -> Result<Json<Vec<Transfer>>, ApiError> {
    let limit = clamp_limit(q.limit);

    // Two filters and a cursor, one prepared statement.
    //
    // `$1 is null or mint = $1` is the trick that keeps one statement for all
    // eight combinations of (mint, authority, cursor) instead of building SQL
    // with string concatenation. When the caller omits the filter we bind NULL
    // and the left side is true, so the right side is never evaluated.
    //
    // The cursor is a ROW COMPARISON: `(slot, signature, ix_index) < (...)` is
    // lexicographic, which matches `order by slot desc, signature desc,
    // ix_index desc` exactly. That is what makes the page boundary stable
    // while rows are being inserted underneath the reader.
    let rows = sqlx::query_as::<_, Transfer>(
        "select signature,
                ix_index::int4 as ix_index,
                slot,
                program,
                mint,
                source,
                destination,
                authority,
                amount::text as amount,
                decimals
           from token_transfers
          where ($1::text is null or mint = $1)
            and ($2::text is null or authority = $2)
            and ($3::bigint is null
                 or (slot, signature, ix_index::int4) < ($3, $4::text, $5::int4))
          order by slot desc, signature desc, ix_index desc
          limit $6",
    )
    .bind(q.mint.as_deref())
    .bind(q.authority.as_deref())
    .bind(q.before_slot)
    .bind(q.before_signature.as_deref())
    .bind(q.before_ix_index)
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;

    Ok(Json(rows))
}

// ---------------------------------------------------------------------------
// GET /transfers/{signature} -- one transaction
// ---------------------------------------------------------------------------

async fn transfers_by_signature(
    State(state): State<AppState>,
    Path(signature): Path<String>,
) -> Result<Json<Vec<Transfer>>, ApiError> {
    // `ix_index asc`, because instruction order is what the transaction
    // actually did. Ordering by slot is meaningless here: one signature lives
    // in exactly one slot.
    //
    // No `limit`: a transaction can only hold so many instructions, and the
    // primary key (signature, ix_index) bounds this by the transaction's own
    // size. Adding a limit would silently truncate a real answer.
    let rows = sqlx::query_as::<_, Transfer>(
        "select signature,
                ix_index::int4 as ix_index,
                slot,
                program,
                mint,
                source,
                destination,
                authority,
                amount::text as amount,
                decimals
           from token_transfers
          where signature = $1
          order by ix_index asc",
    )
    .bind(&signature)
    .fetch_all(&state.pool)
    .await?;

    // An empty result is a 404, not a 200 with `[]`.
    //
    // Honest caveat: we store only *transfers*, not transactions, so this 404
    // cannot distinguish "that transaction contained no token transfers" from
    // "I have never seen that transaction". Both are a 404 today. Telling them
    // apart needs a `transactions` table, which is a day-7 idea.
    if rows.is_empty() {
        return Err(ApiError::NotFound("no transfers for that signature"));
    }

    Ok(Json(rows))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_is_clamped_at_both_ends() {
        // unset -> default
        assert_eq!(clamp_limit(None), 50);
        // 0 would return an empty page forever; negative is nonsense
        assert_eq!(clamp_limit(Some(0)), 1);
        assert_eq!(clamp_limit(Some(-5)), 1);
        // a stranger must not be able to ask for the whole table
        assert_eq!(clamp_limit(Some(10_000)), 200);
        // sensible values pass through untouched
        assert_eq!(clamp_limit(Some(25)), 25);
        assert_eq!(clamp_limit(Some(200)), 200);
    }
}
