//! Decoding: raw instruction bytes -> domain events.
//!
//! This file is pure. Given the same input it always returns the same output,
//! it never touches the network, and it is therefore the easiest part of the
//! whole project to test -- which is why day 10's test suite spends most of its
//! time here.
//!
//! ## How a decoder works
//!
//! 1. Look at `program_id`. Not ours? Return None.
//! 2. Look at `data[0]`, the **discriminator**. That single byte says which
//!    instruction of that program this is.
//! 3. Read the arguments at fixed offsets after it.
//! 4. Read the accounts by **position**, using the order the program defines.
//!
//! Step 4 is the fragile one. If the program reorders its accounts in an
//! upgrade, a hand-written decoder silently reads the wrong account. That is
//! why real indexers generate decoders from an IDL instead.

use crate::domain::{RawIx, TokenTransfer, Txn};

pub const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
pub const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

/// `Transfer { amount: u64 }` -- accounts: [source, destination, authority]
pub const IX_TRANSFER: u8 = 3;

/// `TransferChecked { amount: u64, decimals: u8 }`
/// accounts: [source, mint, destination, authority]
pub const IX_TRANSFER_CHECKED: u8 = 12;

/// Decode every instruction in a transaction, keeping the ones we understand.
pub fn decode(txn: &Txn) -> Vec<TokenTransfer> {
    let mut out = Vec::new();

    for (index, ix) in txn.instructions.iter().enumerate() {
        if let Some(transfer) = decode_ix(txn, ix, index) {
            out.push(transfer);
        }
    }

    out
}

fn decode_ix(txn: &Txn, ix: &RawIx, index: usize) -> Option<TokenTransfer> {
    // 1. Is this a program we know how to read?
    let program = match ix.program_id.as_str() {
        SPL_TOKEN => "spl-token",
        TOKEN_2022 => "token-2022",
        _ => return None,
    };

    // 2. Which instruction? The first byte is the discriminator.
    let kind = *ix.data.first()?;

    // 3. The amount is the next 8 bytes, little-endian, for both variants.
    let amount = read_u64(ix.data.get(1..9)?)?;

    let base = TokenTransfer {
        slot: txn.slot,
        signature: txn.signature.clone(),
        ix_index: index as u16,
        program: program.to_string(),
        mint: None,
        from: String::new(),
        to: String::new(),
        authority: String::new(),
        amount,
        decimals: None,
    };

    match kind {
        IX_TRANSFER => {
            // accounts: [source, destination, authority]
            let [from, to, authority] = get_accounts::<3>(ix)?;
            Some(TokenTransfer {
                from,
                to,
                authority,
                ..base
            })
        }
        IX_TRANSFER_CHECKED => {
            // accounts: [source, mint, destination, authority]
            let [from, mint, to, authority] = get_accounts::<4>(ix)?;
            let decimals = *ix.data.get(9)?; // exactly one byte after the amount
            Some(TokenTransfer {
                from,
                to,
                authority,
                mint: Some(mint),
                decimals: Some(decimals),
                ..base
            })
        }
        _ => None, // mint, burn, approve... not yet. Add them in the exercise.
    }
}

/// Pull exactly N accounts, in order, or give up.
///
/// Returning `[String; N]` means the number of accounts is checked by the
/// type system: you cannot forget the length check.
fn get_accounts<const N: usize>(ix: &RawIx) -> Option<[String; N]> {
    let slice = ix.accounts.get(..N)?;
    let mut out = Vec::with_capacity(N);
    out.extend_from_slice(slice);
    out.try_into().ok()
}

/// Read 8 bytes as a little-endian u64.
///
/// Solana is little-endian everywhere; a big-endian read would give you
/// numbers that look plausible and are completely wrong.
fn read_u64(bytes: &[u8]) -> Option<u64> {
    let array: [u8; 8] = bytes.try_into().ok()?;
    Some(u64::from_le_bytes(array))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn amount_bytes(kind: u8, amount: u64) -> Vec<u8> {
        let mut data = vec![kind];
        data.extend_from_slice(&amount.to_le_bytes());
        data
    }

    fn txn(program_id: &str, accounts: &[&str], data: Vec<u8>) -> Txn {
        Txn {
            slot: 42,
            signature: "sig".into(),
            instructions: vec![RawIx {
                program_id: program_id.into(),
                accounts: accounts.iter().map(|s| s.to_string()).collect(),
                data,
            }],
        }
    }

    #[test]
    fn decodes_transfer_checked() {
        let mut data = amount_bytes(IX_TRANSFER_CHECKED, 1_500_000);
        data.push(6); // decimals

        let t = txn(SPL_TOKEN, &["src", "mint", "dst", "auth"], data);
        let out = decode(&t);

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].amount, 1_500_000);
        assert_eq!(out[0].mint.as_deref(), Some("mint"));
        assert_eq!(out[0].from, "src");
        assert_eq!(out[0].to, "dst");
        assert_eq!(out[0].decimals, Some(6));
        assert_eq!(out[0].ix_index, 0);
    }

    #[test]
    fn transfer_has_no_mint() {
        let t = txn(
            SPL_TOKEN,
            &["src", "dst", "auth"],
            amount_bytes(IX_TRANSFER, 7),
        );
        let out = decode(&t);

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].amount, 7);
        assert!(out[0].mint.is_none()); // legacy Transfer does not carry it
    }

    #[test]
    fn ignores_unknown_programs() {
        let t = txn(
            "SomeOtherProgram",
            &["a", "b", "c"],
            amount_bytes(IX_TRANSFER, 1),
        );
        assert!(decode(&t).is_empty());
    }

    #[test]
    fn ignores_too_few_accounts() {
        // Transfer needs 3 accounts; this has 2. Must not panic.
        let t = txn(SPL_TOKEN, &["src", "dst"], amount_bytes(IX_TRANSFER, 1));
        assert!(decode(&t).is_empty());
    }

    #[test]
    fn ignores_truncated_data() {
        // Discriminator only, no amount. Must not panic.
        let t = txn(SPL_TOKEN, &["src", "dst", "auth"], vec![IX_TRANSFER]);
        assert!(decode(&t).is_empty());
    }

    #[test]
    fn accepts_token_2022() {
        let t = txn(
            TOKEN_2022,
            &["src", "dst", "auth"],
            amount_bytes(IX_TRANSFER, 5),
        );
        let out = decode(&t);
        assert_eq!(out[0].program, "token-2022");
    }
}
