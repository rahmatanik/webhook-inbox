export interface Entry<R = unknown> {
  status: "processing" | "done" | "failed" | "dead";
  attempts: number;
  at: number;
  result?: R;
  error?: string;
}

/** Storage contract. Implement it with Redis/SQL for multi-process deployments. */
export interface Store<R = unknown> {
  get(id: string): Entry<R> | undefined | Promise<Entry<R> | undefined>;
  set(id: string, entry: Entry<R>): void | Promise<void>;
  entries(): Iterable<[string, Entry<R>]> | Promise<Iterable<[string, Entry<R>]>>;
}

export class MemoryStore<R = unknown> implements Store<R> {
  private map = new Map<string, Entry<R>>();
  get(id: string) { return this.map.get(id); }
  set(id: string, e: Entry<R>) { this.map.set(id, e); }
  entries() { return this.map.entries(); }
}

export interface Outcome<R> {
  /** processed = handler ran now · duplicate = already handled (cached result) · failed = handler threw, let the sender retry · dead = gave up */
  status: "processed" | "duplicate" | "failed" | "dead";
  attempts: number;
  result?: R;
  error?: string;
}

export interface InboxOptions<T, R> {
  handler: (payload: T, ctx: { id: string; attempt: number }) => Promise<R> | R;
  /** Failed deliveries are retried until this many attempts, then marked dead. Default 5. */
  maxAttempts?: number;
  /** How long finished entries are remembered. Default 24h. */
  ttlMs?: number;
  store?: Store<R>;
  now?: () => number;
}

export function createInbox<T = unknown, R = unknown>(opts: InboxOptions<T, R>) {
  const store = opts.store ?? new MemoryStore<R>();
  const maxAttempts = opts.maxAttempts ?? 5;
  const ttl = opts.ttlMs ?? 24 * 3600_000;
  const now = opts.now ?? Date.now;
  const inflight = new Map<string, Promise<Outcome<R>>>();

  async function run(id: string, payload: T, prevAttempts: number): Promise<Outcome<R>> {
    const attempt = prevAttempts + 1;
    await store.set(id, { status: "processing", attempts: attempt, at: now() });
    try {
      const result = await opts.handler(payload, { id, attempt });
      await store.set(id, { status: "done", attempts: attempt, at: now(), result });
      return { status: "processed", attempts: attempt, result };
    } catch (e) {
      const error = e instanceof Error ? e.message : String(e);
      const dead = attempt >= maxAttempts;
      await store.set(id, { status: dead ? "dead" : "failed", attempts: attempt, at: now(), error });
      return { status: dead ? "dead" : "failed", attempts: attempt, error };
    }
  }

  return {
    /** Handle one delivery. Respond 2xx for processed/duplicate/dead, 5xx for failed (so the sender retries). */
    async receive(id: string, payload: T): Promise<Outcome<R>> {
      const running = inflight.get(id);
      if (running) { const o = await running; return { ...o, status: o.status === "processed" ? "duplicate" : o.status }; }
      // Register synchronously (before any await) so concurrent deliveries of the same id share one run.
      const p = (async (): Promise<Outcome<R>> => {
        const prev = await store.get(id);
        if (prev) {
          const fresh = now() - prev.at < ttl;
          if (prev.status === "done" && fresh) return { status: "duplicate", attempts: prev.attempts, result: prev.result };
          if (prev.status === "dead") return { status: "dead", attempts: prev.attempts, error: prev.error };
        }
        return run(id, payload, prev && prev.status === "failed" ? prev.attempts : 0);
      })().finally(() => inflight.delete(id));
      inflight.set(id, p);
      return p;
    },
    /** Events that exhausted their attempts — inspect or replay them. */
    async deadLetters(): Promise<Array<{ id: string; entry: Entry<R> }>> {
      const out: Array<{ id: string; entry: Entry<R> }> = [];
      for (const [id, entry] of await store.entries()) if (entry.status === "dead") out.push({ id, entry });
      return out;
    },
    /** Forget a dead/failed event so the next delivery runs again from attempt 1. */
    async reset(id: string) { await store.set(id, { status: "failed", attempts: 0, at: 0 }); },
  };
}

/** Pick a delivery id from common provider headers, falling back to `payload.id`. */
export function deliveryId(headers: Record<string, string | string[] | undefined>, payload?: unknown): string | undefined {
  const keys = ["x-webhook-id", "webhook-id", "x-github-delivery", "x-shopify-webhook-id", "x-wc-webhook-delivery-id", "x-request-id", "idempotency-key"];
  const lower = Object.fromEntries(Object.entries(headers).map(([k, v]) => [k.toLowerCase(), v]));
  for (const k of keys) {
    const v = lower[k];
    if (typeof v === "string" && v) return v;
    if (Array.isArray(v) && v[0]) return v[0];
  }
  const id = (payload as { id?: unknown } | undefined)?.id;
  return typeof id === "string" || typeof id === "number" ? String(id) : undefined;
}
