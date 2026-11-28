import type { Cursor, Health, Stats, Transfer } from "./types";

/**
 * Server-side only. `API_URL` deliberately has no `NEXT_PUBLIC_` prefix, which
 * means Next will refuse to inline it into browser code.
 *
 * The browser never talks to the indexer API. It talks to this Next server,
 * which talks to the API. Three reasons:
 *
 *   1. No CORS. The API stays closed to the internet, which is where a
 *      write-capable neighbour lives.
 *   2. `127.0.0.1` is meaningless from a browser on another machine.
 *   3. Any secret the API ever needs stays on the server.
 */
const BASE = process.env.API_URL ?? "http://127.0.0.1:8080";

/** Thrown when the API is unreachable or unhappy -- distinct from "no rows". */
export class ApiDown extends Error {}

async function get<T>(path: string): Promise<T> {
  let res: Response;
  try {
    // No `cache: "no-store"` here on purpose. This project runs with
    // `cacheComponents: true`, where nothing is cached unless it is inside a
    // `use cache` scope -- so the default is already "ask the API every time".
    // Passing the old option would be noise, and Next 16 warns about it.
    res = await fetch(`${BASE}${path}`, {
      signal: AbortSignal.timeout(3000),
    });
  } catch {
    throw new ApiDown(`API unreachable at ${BASE}`);
  }

  if (!res.ok) {
    throw new ApiDown(`${path} responded ${res.status}`);
  }

  return (await res.json()) as T;
}

export const getHealth = () => get<Health>("/health");
export const getStats = () => get<Stats>("/stats");

export async function getTransfers(params: {
  mint?: string;
  authority?: string;
  cursor?: Cursor | null;
  limit?: number;
}): Promise<Transfer[]> {
  const q = new URLSearchParams();
  if (params.mint) q.set("mint", params.mint);
  if (params.authority) q.set("authority", params.authority);
  if (params.limit) q.set("limit", String(params.limit));
  if (params.cursor) {
    q.set("before_slot", String(params.cursor.before_slot));
    q.set("before_signature", params.cursor.before_signature);
    q.set("before_ix_index", String(params.cursor.before_ix_index));
  }

  const qs = q.toString();
  return get<Transfer[]>(`/transfers${qs ? `?${qs}` : ""}`);
}
