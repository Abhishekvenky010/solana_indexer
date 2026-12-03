//! Replay dead-letter files back into Postgres.
//!
//! The indexer writes a batch to `dlq/batch-<slot>-<stamp>.jsonl` when the
//! database refuses it after every retry. Those rows are durable but **not in
//! Postgres**. This tool is the other half of that promise: it reads the files
//! and inserts them.
//!
//!     cargo run --bin replay_dlq            # replay everything in ./dlq
//!     cargo run --bin replay_dlq -- <dir>   # replay a different directory
//!
//! Replay is safe to run twice: the insert is `on conflict do nothing`, so a
//! row that already exists is skipped and counted as a duplicate. It also never
//! touches the checkpoint -- replaying an old batch must not drag the live
//! indexer backwards.
//!
//! After a file is fully replayed it is moved to `<dir>/replayed/`, so a second
//! run does not do the same work again. The move is the acknowledgement.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use solana_indexer::domain::TokenTransfer;
use solana_indexer::store;

/// Rows per INSERT. Same idea as the indexer's batch size: one round trip for
/// many rows, without building a statement so large it times out.
const CHUNK: usize = 500;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let dir = std::env::args().nth(1).unwrap_or_else(|| "dlq".to_string());
    let dir = PathBuf::from(dir);

    if !dir.is_dir() {
        bail!("{} is not a directory", dir.display());
    }

    let url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set (check .env)")?;
    let pool = store::connect(&url).await?;

    let replayed_dir = dir.join("replayed");
    std::fs::create_dir_all(&replayed_dir)
        .with_context(|| format!("could not create {}", replayed_dir.display()))?;

    let mut files = 0usize;
    let mut rows_seen = 0usize;
    let mut rows_new = 0usize;

    for entry in std::fs::read_dir(&dir).context("could not read dlq directory")? {
        let path = entry?.path();

        // Only the JSONL files this tool wrote. `replayed/` is a directory and
        // is skipped by the extension check.
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }

        let batch = read_batch(&path)?;
        rows_seen += batch.len();

        for chunk in batch.chunks(CHUNK) {
            rows_new += store::insert_transfers(&pool, chunk).await? as usize;
        }

        // Move last: if the process dies mid-replay, the file stays and the
        // next run retries it. Idempotent, so a partial replay is harmless.
        let name = path.file_name().context("file has no name")?;
        std::fs::rename(&path, replayed_dir.join(name))
            .with_context(|| format!("could not move {} aside", path.display()))?;

        files += 1;
        tracing::info!("replayed {}", path.display());
    }

    let duplicates = rows_seen.saturating_sub(rows_new);
    tracing::info!(
        "{files} file(s): {rows_seen} rows read, {rows_new} new, {duplicates} already present"
    );

    Ok(())
}

/// Read one JSONL file into rows.
///
/// A malformed line is an error, not something to skip: a replay tool that
/// silently drops the rows it cannot parse is worse than one that stops.
fn read_batch(path: &Path) -> Result<Vec<TokenTransfer>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("could not read {}", path.display()))?;

    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let row = parse_row(line)
            .with_context(|| format!("{}:{}: malformed row", path.display(), n + 1))?;
        out.push(row);
    }
    Ok(out)
}

fn parse_row(line: &str) -> Result<TokenTransfer> {
    let v: serde_json::Value = serde_json::from_str(line).context("invalid JSON")?;

    let slot = v["slot"].as_u64().context("missing slot")?;
    let signature = v["signature"]
        .as_str()
        .context("missing signature")?
        .to_string();
    let ix_index = v["ix_index"].as_u64().context("missing ix_index")? as u16;
    let program = v["program"]
        .as_str()
        .context("missing program")?
        .to_string();
    let mint = v["mint"].as_str().map(str::to_string);
    let from = v["from"].as_str().context("missing from")?.to_string();
    let to = v["to"].as_str().context("missing to")?.to_string();
    let authority = v["authority"]
        .as_str()
        .context("missing authority")?
        .to_string();

    // `amount` is written as a string to survive JavaScript. Accept a bare
    // number too, in case a file predates that decision.
    let amount = match &v["amount"] {
        serde_json::Value::String(s) => s.parse::<u64>().context("amount is not a u64")?,
        serde_json::Value::Number(n) => n.as_u64().context("amount is not a u64")?,
        other => bail!("amount has unexpected type: {other}"),
    };

    let decimals = v["decimals"].as_u64().map(|d| d as u8);

    Ok(TokenTransfer {
        slot,
        signature,
        ix_index,
        program,
        mint,
        from,
        to,
        authority,
        amount,
        decimals,
    })
}
