/** Display helpers. No number parsing, on purpose. See `formatAmount`. */

export function short(value: string, keep = 4): string {
  if (value.length <= keep * 2 + 1) return value;
  return `${value.slice(0, keep)}…${value.slice(-keep)}`;
}

export function count(value: number): string {
  return new Intl.NumberFormat("en-US").format(value);
}

/** 45 -> "45s ago", 3700 -> "1h ago". */
export function ago(seconds: number): string {
  if (seconds < 1) return "just now";
  if (seconds < 60) return `${Math.floor(seconds)}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86_400)}d ago`;
}

/**
 * Turn base units into a human amount WITHOUT ever producing a JS number.
 *
 * `10_000_000` with 6 decimals is `10`. The tempting version is:
 *
 *     (Number(amount) / 10 ** decimals).toFixed(decimals)
 *
 * which is the exact bug the API's string type exists to avoid: `Number()`
 * rounds anything above 2^53. Pure string slicing is exact at any size, and it
 * costs four lines.
 */
export function formatAmount(amount: string, decimals: number | null): string {
  if (!decimals || decimals <= 0) return amount;

  const padded = amount.padStart(decimals + 1, "0");
  const whole = padded.slice(0, -decimals);
  const fraction = padded.slice(-decimals).replace(/0+$/, "");

  return fraction ? `${whole}.${fraction}` : whole;
}
