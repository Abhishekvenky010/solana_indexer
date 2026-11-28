# Day 5 — something to look at

The API answered questions; nobody could see the answers. Today there's a
dashboard.

**Result:** `http://localhost:3000` renders real rows from Neon, filters by mint
or wallet, pages with the API's cursor, and says something useful when the API
is down.

```
Slot       Mint             Amount        Authority        Signature
524620272  unknown          20000000      H3sjy…cV79w      245Ywg…EZosT5
524620264  yq1dX…PKeTr      100           FnTyV…ECxrU      2qnbea…Fw6Kch
524620262  unknown          18670468      4tvns…UVWHo      3MaEp8…tMCeEH
```

(Four digits of precision everywhere, `unknown` where legacy `Transfer` had no
mint, and amounts rendered as decimal tokens rather than raw base units.)

## Run it — three terminals

```bash
# 1. the indexer
cargo run --bin solana-indexer

# 2. the API
cargo run --bin api

# 3. the dashboard
cd dashboard && cp .env.example .env.local && npm run dev
```

## The one architectural decision: the browser never talks to the API

```
browser → Next.js server → Rust API → Postgres
```

Not `browser → API`. Three reasons:

1. **No CORS.** The API can stay bound to `127.0.0.1` and closed to the world.
   A read API sitting next to a write-capable indexer is not a thing to expose.
2. **`127.0.0.1` is meaningless from a browser on another machine.** Server-side
   fetch happens on the machine where the API actually lives.
3. **Secrets stay server-side.** If the API ever grows a token, it lives in a
   non-`NEXT_PUBLIC_` env var and never reaches the client bundle.

The cost: every request takes one extra hop. For a dashboard, who cares.

## Next 16 broke three assumptions

This project runs with `cacheComponents: true` (it's on by default in the
generated config). That changes the rules, and the docs in
`node_modules/next/dist/docs/` say so:

| I assumed | Reality in Next 16 + Cache Components |
|---|---|
| `export const dynamic = "force-dynamic"` | **a build error.** Route segment configs are replaced by `use cache` / `<Suspense>` |
| `fetch(..., { cache: "no-store" })` | unnecessary. Nothing is cached unless it's inside a `use cache` scope |
| await `searchParams` at the top of the page | must happen **inside `<Suspense>`**, or the build fails: the static shell has to be sendable before the data exists |

So the page is split:

```tsx
export default function Page({ searchParams }: PageProps<"/">) {
  return (
    <Suspense fallback={<Loading />}>
      <Content searchParams={searchParams} />
    </Suspense>
  );
}
```

`Page` renders instantly (skeleton). `Content` does the waiting. The build
reports `◐ /` — **Partial Prerender**, which is exactly the intended shape.

This is worth remembering as a working habit: *the framework told me no, I read
its docs, I changed the design.* That is not the same as guessing until it
compiles.

## Pagination is just a URL

The API's cursor is three values. The dashboard puts them in the query string:

```
/?cursor=524620235:2UpBK…:4
```

and the "next page" link is:

```tsx
const last = rows.at(-1);
const nextCursor = last ? `${last.slot}:${last.signature}:${last.ix_index}` : null;
```

**No client state, no `useState` for a page number, no cache to invalidate.** The
page is a function of the URL, so it's shareable, bookmarkable, back-button
correct, and it works with JavaScript disabled. That is what a keyset cursor
buys you — the position is data, not a number you increment.

The cursor is parsed defensively (`parseCursor`): junk becomes `null`, which
means "first page", instead of a 500.

## Formatting an amount without ever making it a number

The API sends `"amount": "100000000"` with `decimals: 6`. The tempting version:

```ts
(Number(amount) / 10 ** decimals).toFixed(decimals)   // ❌
```

That's the exact bug day 4 avoided on the Rust side, reintroduced on the client.
`Number()` rounds anything above 2^53.

```ts
const padded = amount.padStart(decimals + 1, "0");
const whole = padded.slice(0, -decimals);
const fraction = padded.slice(-decimals).replace(/0+$/, "");
```

String slicing is exact at any size and it's four lines. **The guarantee only
holds if it holds on both sides of the wire.**

## "API down" is not "no rows"

```tsx
catch (err) {
  if (err instanceof ApiDown) return <ApiDownPage message={err.message} />;
  throw err;
}
```

An empty table means "nothing matched". A down API means "I don't know". Showing
an empty table for both is the dashboard equivalent of a lying health check — and
it is the most common bug in every dashboard you have ever used.

The down page also prints the two commands to start, because a 3am error message
that doesn't tell you what to do is a riddle.

## Auto-refresh, and its honest limits

```tsx
const id = setInterval(() => router.refresh(), 10_000);
```

`router.refresh()` re-runs the server components and re-renders with fresh data.
No websocket, no cache invalidation, no client-side data store.

Limits, stated plainly:

- data is up to 10 seconds stale
- every viewer costs the API one `Promise.all` of three queries per tick
- it's polling: 1,000 viewers means ~100 requests/second of `count(distinct …)`

A websocket or SSE is the upgrade when that matters. It doesn't matter at one
viewer, and pretending otherwise would be theatre.

## What the dashboard does not do

- no authentication — it's a local dev dashboard
- no charts (a transfers-per-minute sparkline needs a `date_trunc` endpoint)
- no "click a mint to see that token's page" (that's a second route)
- no pagination *backwards*; the cursor only walks towards older data
- `next build` works, but there is no test — the API's `clamp_limit` test is the
  only test on the read path

## Exercises

### 1. Make the empty table lie
Stop the API and load the page. Then change the `catch` to `return <Dashboard
rows={[]} …/>`. You now have a dashboard that shows "No transfers indexed yet"
while the API is dead. That's the bug.

### 2. Break the amount formatter
Replace `formatAmount` with the `Number()` version. Find a transfer whose amount
is above 2^53 base units and compare the two outputs. (If the table has none, set
`amount` to `"9007199254740993"` in a test.)

### 3. Make paging unstable
Change the API's `order by` to `order by slot desc` only, keeping the cursor
comparison. Page twice, then explain the duplicates.

### 4. Watch a query cost money
Open the dashboard with auto-refresh on and watch Neon's query count for a
minute. Then imagine 100 users.

## Checkpoint

1. Why doesn't the browser call the API directly?
2. What did `cacheComponents` force you to change, and why does `<Suspense>`
   make sense there rather than being a nuisance?
3. Where does the dashboard's page number live? (Trick question.)
4. Why can't you compute the display amount with `Number()`?
5. What is the difference between "no rows" and "API down", and where does the
   code express it?

## Where we are

```
gRPC → bucket → decode → batch → Postgres → API → Next.js → a human
```

Every arrow is real. What's missing is knowing whether any of it is healthy
without looking at it — metrics, counters, and the gap detector. Day 6.
