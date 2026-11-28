"use client";

import { useRouter } from "next/navigation";
import { useEffect, useState } from "react";

/**
 * Re-fetch the page's server data every few seconds.
 *
 * `router.refresh()` re-runs the server components and re-renders with new
 * data, without a full page load and without losing your scroll position.
 * It is the cheapest possible "live" dashboard: no websocket, no client
 * state, no cache to invalidate.
 *
 * The tradeoff is that it is *polling*: the data is up to 10s stale, and every
 * client costs the API one request per interval. Fine for one viewer, not for
 * a thousand -- a websocket or SSE is the next step.
 */
export default function AutoRefresh({ seconds = 10 }: { seconds?: number }) {
  const router = useRouter();
  const [on, setOn] = useState(true);
  const [ticks, setTicks] = useState(0);

  useEffect(() => {
    if (!on) return;
    const id = setInterval(() => {
      router.refresh();
      setTicks((t) => t + 1);
    }, seconds * 1000);
    return () => clearInterval(id);
  }, [on, router, seconds]);

  return (
    <button
      type="button"
      onClick={() => setOn((v) => !v)}
      className="flex items-center gap-2 rounded-full border border-neutral-300 px-3 py-1 text-xs text-neutral-600 transition hover:border-neutral-400 dark:border-neutral-700 dark:text-neutral-300"
      title={on ? "Click to pause auto-refresh" : "Click to resume auto-refresh"}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${
          on ? "animate-pulse bg-emerald-500" : "bg-neutral-400"
        }`}
      />
      {on ? `live · ${seconds}s` : "paused"}
      {ticks > 0 && <span className="text-neutral-400">#{ticks}</span>}
    </button>
  );
}
