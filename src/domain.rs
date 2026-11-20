//! Pure data types. No network, no database, no vendor crates.
//!
//! Everything in this file could be pasted into any Rust project and compile.
//! That is deliberate: the domain is the one part of the system that should
//! never need to change when a provider or a database does.

// Some fields are only read once we persist to Postgres (day 3). Keeping them
// now means the day-3 change is a SQL statement, not a type refactor.
#![allow(dead_code)]

/// One instruction from a transaction, already lifted out of the wire format.
///
/// The producer (adapter) is responsible for turning the gRPC bytes into this.
/// The decoder (also ours) is responsible for turning this into domain events.
/// Neither side knows about the other's vendor types.
#[derive(Debug, Clone)]
pub struct RawIx {
    /// The program being invoked, base58.
    pub program_id: String,
    /// Accounts passed to the instruction, base58, in order.
    pub accounts: Vec<String>,
    /// Raw instruction data (first byte is the discriminator).
    pub data: Vec<u8>,
}

/// A transaction as it travels through the pipeline.
#[derive(Debug, Clone)]
pub struct Txn {
    pub slot: u64,
    pub signature: String,
    pub instructions: Vec<RawIx>,
}

/// An SPL token transfer we understood.
///
/// `from` / `to` are *token accounts*, not wallets. The wallet that signed is
/// `authority`. This distinction matters: one wallet can own many token
/// accounts, and a user's "balance" is the sum across them.
#[derive(Debug, Clone)]
pub struct TokenTransfer {
    pub slot: u64,
    pub signature: String,
    /// Position of the instruction inside the transaction. Together with the
    /// signature this is the idempotency key in the database.
    pub ix_index: u16,
    /// Which token program handled it: `spl-token` or `token-2022`.
    pub program: String,
    /// Only known for `TransferChecked`. Legacy `Transfer` does not carry it,
    /// and looking it up would need an extra RPC call per transfer.
    pub mint: Option<String>,
    pub from: String,
    pub to: String,
    pub authority: String,
    /// Raw amount in the mint's smallest unit. 1 SOL = 1_000_000_000 lamports;
    /// for tokens it is 10^decimals.
    pub amount: u64,
    pub decimals: Option<u8>,
}
