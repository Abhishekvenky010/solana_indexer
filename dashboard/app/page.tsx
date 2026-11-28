import Link from "next/link";
import { Suspense } from "react";

import AutoRefresh from "@/components/auto-refresh";
import Stat from "@/components/stat";
import { ApiDown, getHealth, getStats, getTransfers } from "@/lib/api";
import { ago, count, formatAmount, short } from "@/lib/format";
import type { Cursor, Health, Stats, Transfer } from "@/lib/types";

const PAGE_SIZE = 20;

type Search = {
  mint?: string;
  authority?: string;
  cursor?: string;
};

type RawSearch = { [key: string]: string | string[] | undefined };

/** `?mint=a&mint=b` arrives as an array. Take the first, ignore the rest. */
function one(v: string | string[] | undefined): string | undefined {
  return Array.isArray(v) ? v[0] : v;
}

/** "524620264:2qnb…:0" -> a typed cursor, or null if the client sent junk. */
function parseCursor(raw?: string): Cursor | null {
  if (!raw) return null;

  const [slot, signature, ix] = raw.split(":");
  const before_slot = Number(slot);
  const before_ix_index = Number(ix);

  if (!Number.isInteger(before_slot) || !signature || !Number.isInteger(before_ix_index)) {
    return null; // ignore a broken cursor instead of returning 500
  }

  return { before_slot, before_signature: signature, before_ix_index };
}

/** Keep the filters when paging; drop them when starting a new search. */
function href(params: { mint?: string; authority?: string; cursor?: string }): string {
  const q = new URLSearchParams();
  if (params.mint) q.set("mint", params.mint);
  if (params.authority) q.set("authority", params.authority);
  if (params.cursor) q.set("cursor", params.cursor);
  const s = q.toString();
  return s ? `/?${s}` : "/";
}

/**
 * `searchParams` is request data, so this whole page is dynamic.
 *
 * This project runs with `cacheComponents: true`, which means:
 *   - `export const dynamic = 'force-dynamic'` is an ERROR, not a hint
 *   - nothing is cached unless it is inside a `use cache` scope
 *   - anything that reads request data must sit inside `<Suspense>`, so the
 *     static shell can be sent first and the data can stream in behind it
 *
 * Hence the split: `Page` is the shell, `Content` does the waiting.
 */
export default function Page({ searchParams }: PageProps<"/">) {
  return (
    <Suspense fallback={<Loading />}>
      <Content searchParams={searchParams} />
    </Suspense>
  );
}

async function Content({ searchParams }: { searchParams: Promise<RawSearch> }) {
  const raw = await searchParams;
  const sp: Search = {
    mint: one(raw.mint),
    authority: one(raw.authority),
    cursor: one(raw.cursor),
  };
  const cursor = parseCursor(sp.cursor);

  try {
    // Three requests in parallel, not in sequence.
    const [health, stats, rows] = await Promise.all([
      getHealth(),
      getStats(),
      getTransfers({ mint: sp.mint, authority: sp.authority, cursor, limit: PAGE_SIZE }),
    ]);

    return <Dashboard sp={sp} cursor={cursor} health={health} stats={stats} rows={rows} />;
  } catch (err) {
    // "The API is down" and "there is no data" are different sentences, and a
    // dashboard that shows an empty table for both is lying to you.
    if (err instanceof ApiDown) return <ApiDownPage message={err.message} />;
    throw err;
  }
}

function Dashboard({
  sp,
  cursor,
  health,
  stats,
  rows,
}: {
  sp: Search;
  cursor: Cursor | null;
  health: Health;
  stats: Stats;
  rows: Transfer[];
}) {
  // "Continue from the last row you saw." That is the whole pagination API.
  const last = rows.at(-1);
  const nextCursor = last ? `${last.slot}:${last.signature}:${last.ix_index}` : null;

  const filtered = Boolean(sp.mint || sp.authority);
  const stale = health.staleness_seconds > 300;

  return (
    <main className="mx-auto max-w-6xl px-6 py-10">
      <header className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">Solana token transfers</h1>
          <p className="mt-1 text-sm text-neutral-500">
            devnet · SPL Token + Token-2022 · indexed live via Yellowstone gRPC
          </p>
        </div>
        <AutoRefresh seconds={10} />
      </header>

      <section className="mt-8 grid grid-cols-2 gap-3 sm:grid-cols-4">
        <Stat
          label="Rows"
          value={count(stats.rows)}
          hint={`${count(stats.signatures)} transactions`}
        />
        <Stat label="Mints" value={count(stats.mints)} hint="distinct tokens seen" />
        <Stat label="Last hour" value={count(stats.last_hour)} hint="rows written" />
        <Stat
          label="Last commit"
          value={ago(health.staleness_seconds)}
          hint={`slot ${count(health.last_slot)}`}
          warn={stale}
        />
      </section>

      <form
        action="/"
        method="get"
        className="mt-8 flex flex-wrap items-end gap-3 rounded-xl border border-neutral-200 bg-white p-4 dark:border-neutral-800 dark:bg-neutral-900"
      >
        <label className="flex-1 text-xs">
          <span className="text-neutral-500">Mint</span>
          <input
            name="mint"
            defaultValue={sp.mint ?? ""}
            placeholder="token mint address"
            spellCheck={false}
            className="mt-1 w-full rounded-lg border border-neutral-300 bg-transparent px-3 py-1.5 font-mono text-xs outline-none focus:border-neutral-500 dark:border-neutral-700"
          />
        </label>
        <label className="flex-1 text-xs">
          <span className="text-neutral-500">Authority (wallet)</span>
          <input
            name="authority"
            defaultValue={sp.authority ?? ""}
            placeholder="owner wallet address"
            spellCheck={false}
            className="mt-1 w-full rounded-lg border border-neutral-300 bg-transparent px-3 py-1.5 font-mono text-xs outline-none focus:border-neutral-500 dark:border-neutral-700"
          />
        </label>
        <button
          type="submit"
          className="rounded-lg bg-neutral-900 px-4 py-2 text-xs font-medium text-white dark:bg-white dark:text-neutral-900"
        >
          Filter
        </button>
        {filtered && (
          <Link href="/" className="px-2 py-2 text-xs text-neutral-500 underline">
            reset
          </Link>
        )}
      </form>

      <section className="mt-4 overflow-hidden rounded-xl border border-neutral-200 dark:border-neutral-800">
        <table className="w-full text-left text-sm">
          <thead className="bg-neutral-50 text-xs uppercase tracking-wide text-neutral-500 dark:bg-neutral-900">
            <tr>
              <th className="px-4 py-2 font-medium">Slot</th>
              <th className="px-4 py-2 font-medium">Mint</th>
              <th className="px-4 py-2 text-right font-medium">Amount</th>
              <th className="px-4 py-2 font-medium">Authority</th>
              <th className="px-4 py-2 font-medium">Signature</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-neutral-200 dark:divide-neutral-800">
            {rows.map((t) => (
              <tr
                key={`${t.signature}:${t.ix_index}`}
                className="hover:bg-neutral-50 dark:hover:bg-neutral-900/60"
              >
                <td className="whitespace-nowrap px-4 py-2 font-mono text-xs tabular-nums text-neutral-500">
                  {t.slot}
                </td>
                <td className="px-4 py-2 font-mono text-xs">
                  {t.mint ? (
                    short(t.mint, 5)
                  ) : (
                    <span
                      className="text-neutral-400"
                      title="Legacy Transfer does not carry the mint in its instruction data"
                    >
                      unknown
                    </span>
                  )}
                </td>
                <td className="whitespace-nowrap px-4 py-2 text-right font-mono text-xs tabular-nums">
                  {formatAmount(t.amount, t.decimals)}
                </td>
                <td className="px-4 py-2 font-mono text-xs text-neutral-500">
                  {short(t.authority, 5)}
                </td>
                <td className="px-4 py-2 font-mono text-xs text-neutral-500">
                  {short(t.signature, 6)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>

        {rows.length === 0 && (
          <div className="px-4 py-10 text-center text-sm text-neutral-500">
            {filtered
              ? "No transfers match those filters."
              : "No transfers indexed yet. Start the indexer."}
          </div>
        )}
      </section>

      <nav className="mt-4 flex items-center justify-between text-xs text-neutral-500">
        <span>
          {rows.length} row{rows.length === 1 ? "" : "s"}
          {cursor && !filtered ? " · continuing from your cursor" : ""}
        </span>
        <div className="flex gap-4">
          {cursor && (
            <Link href={href({ mint: sp.mint, authority: sp.authority })} className="underline">
              ← first page
            </Link>
          )}
          {nextCursor && (
            <Link
              href={href({ mint: sp.mint, authority: sp.authority, cursor: nextCursor })}
              className="underline"
            >
              next page →
            </Link>
          )}
        </div>
      </nav>
    </main>
  );
}

function Loading() {
  return (
    <main className="mx-auto max-w-6xl px-6 py-10">
      <div className="h-8 w-64 animate-pulse rounded bg-neutral-200 dark:bg-neutral-800" />
      <div className="mt-8 grid grid-cols-2 gap-3 sm:grid-cols-4">
        {[0, 1, 2, 3].map((i) => (
          <div
            key={i}
            className="h-24 animate-pulse rounded-xl bg-neutral-200 dark:bg-neutral-800"
          />
        ))}
      </div>
      <div className="mt-8 h-64 animate-pulse rounded-xl bg-neutral-200 dark:bg-neutral-800" />
    </main>
  );
}

function ApiDownPage({ message }: { message: string }) {
  return (
    <main className="mx-auto max-w-2xl px-6 py-24">
      <h1 className="text-2xl font-semibold">The API is not answering</h1>
      <p className="mt-3 text-sm text-neutral-500">{message}</p>
      <pre className="mt-6 overflow-x-auto rounded-xl border border-neutral-200 bg-neutral-50 p-4 text-xs dark:border-neutral-800 dark:bg-neutral-900">
        {`# in one terminal
cargo run --bin api

# in another
cargo run --bin solana-indexer`}
      </pre>
      <p className="mt-6 text-xs text-neutral-500">
        This page distinguishes &quot;the API is down&quot; from &quot;there is no data&quot;. A
        dashboard that shows an empty table for both is lying to you.
      </p>
    </main>
  );
}
