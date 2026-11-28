/**
 * The JSON the API returns, typed.
 *
 * These interfaces mirror the Rust structs in `src/bin/api.rs`. There is no
 * code generation here on purpose: the surface is small enough that a
 * hand-written type is cheaper than a schema pipeline, and it forces you to
 * look at both sides when one changes.
 *
 * If this ever drifts, the symptom is a field that renders as `undefined`.
 */

export interface Health {
  ok: boolean;
  /** `last_slot` committed by the indexer. */
  last_slot: number;
  /**
   * Seconds since that commit. NOT chain lag -- a quiet chain and a stuck
   * indexer both show a growing number here.
   */
  staleness_seconds: number;
  uptime_seconds: number;
}

export interface Stats {
  rows: number;
  signatures: number;
  mints: number;
  min_slot: number | null;
  max_slot: number | null;
  last_hour: number;
  checkpoint: number;
}

export interface Transfer {
  signature: string;
  ix_index: number;
  slot: number;
  program: string;
  /** null for legacy `Transfer`, which does not carry the mint. */
  mint: string | null;
  source: string;
  destination: string;
  authority: string;
  /**
   * A STRING, and it stays a string.
   *
   * JSON numbers are IEEE-754 doubles in JavaScript. Above 2^53 they are
   * rounded silently. A u64 token amount reaches 1.8e19, so parsing this into
   * a `number` -- even just to display it -- would show a wrong balance with
   * no error anywhere.
   */
  amount: string;
  decimals: number | null;
}

/** The three values that identify a row, used as a "continue from here" cursor. */
export interface Cursor {
  before_slot: number;
  before_signature: string;
  before_ix_index: number;
}
