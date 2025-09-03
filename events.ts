export type EventSchema = Record<string, string | number | boolean> | undefined;

export type Tier = {
  id: string;
  bucketSizeMs: number;
  retentionMs: number;
};

export type FactorConfig = {
  baseBucketSizeMs: number;
  factor: number;
  tiers: number;
  now?: () => number;
  autoCompactIntervalMs?: number;
};

export type EventStore = {
  data: Record<string, number>;
  lastCompactionMs: number;
};

export type CreateStoreOptions = {
  data?: Record<string, number>;
  lastCompactionMs?: number;
};

export function createStore(opts: CreateStoreOptions = {}): EventStore {
  return {
    data: opts.data ? { ...opts.data } : {},
    lastCompactionMs: opts.lastCompactionMs ?? 0,
  };
}

function stableStateKey(state: EventSchema): string {
  if (!state) return "default";
  const keys = Object.keys(state).sort();
  const parts: string[] = [];
  for (const k of keys) parts.push(`${k}=${String(state[k])}`);
  return parts.join("&");
}

function alignToBucketStart(ts: number, bucketSizeMs: number): number {
  return Math.floor(ts / bucketSizeMs) * bucketSizeMs;
}

function keyFor(tierId: string, stateKey: string, bucketStartMs: number) {
  return `v1|${tierId}|${stateKey}|${bucketStartMs}`;
}

function tierIdForBucket(bucketSizeMs: number) {
  return `b${bucketSizeMs}`;
}

function parseBucketFromKey(key: string): number | undefined {
  const parts = key.split("|");
  const last = parts[parts.length - 1];
  const n = Number(last);
  return Number.isFinite(n) ? n : undefined;
}

function parseBucketSizeFromKey(key: string): number | undefined {
  const parts = key.split("|");
  const tierPart = parts[1]; // e.g., b60000
  if (!tierPart || tierPart[0] !== "b") return undefined;
  const n = Number(tierPart.slice(1));
  return Number.isFinite(n) ? n : undefined;
}

function parseStateFromKey(key: string): string | undefined {
  const parts = key.split("|");
  return parts[2];
}

function generateTiers(cfg: FactorConfig): Tier[] {
  const factor = Math.max(2, Math.floor(cfg.factor));
  const total = Math.max(1, Math.floor(cfg.tiers));
  const base = Math.max(1, Math.floor(cfg.baseBucketSizeMs));
  const tiers: Tier[] = [];
  for (let i = 0; i < total; i++) {
    const bucketSizeMs = base * Math.pow(factor, i);
    const retentionMs = bucketSizeMs * factor; // keep ~factor buckets per tier
    tiers.push({
      id: tierIdForBucket(bucketSizeMs),
      bucketSizeMs,
      retentionMs,
    });
  }
  return tiers;
}

export function writeEvent(
  store: EventStore,
  date: Date,
  cfg: FactorConfig,
  state?: EventSchema,
): EventStore {
  const now = cfg.now ?? Date.now;
  const ts = date.getTime();
  const stateKey = stableStateKey(state);
  const tiers = generateTiers(cfg);

  const smallest = tiers[0];
  const bucket = alignToBucketStart(ts, smallest.bucketSizeMs);
  const key = keyFor(smallest.id, stateKey, bucket);
  const data = { ...store.data };
  data[key] = (data[key] ?? 0) + 1;

  let next: EventStore = { ...store, data };
  const auto = cfg.autoCompactIntervalMs ?? 10_000;
  const nowMs = now();
  if (nowMs - store.lastCompactionMs >= auto) next = compact(next, cfg);
  return next;
}

export function queryEvents(
  store: EventStore,
  start: Date,
  cfg: FactorConfig,
  end: Date,
  state?: EventSchema,
): { count: number; state: EventStore } {
  const startMs = start.getTime();
  const endMs = end.getTime();
  if (endMs < startMs) return { count: 0, state: store };

  const hasFilter = state !== undefined;
  const stateKey = hasFilter ? stableStateKey(state) : undefined;

  let total = 0;
  for (const [k, v] of Object.entries(store.data)) {
    if (hasFilter) {
      if (!k.includes(`|${stateKey}|`)) continue;
    }
    const bucketSize = parseBucketSizeFromKey(k);
    const bucketStart = parseBucketFromKey(k);
    if (bucketSize === undefined || bucketStart === undefined) continue;
    const bucketEnd = bucketStart + bucketSize - 1;
    if (bucketEnd < startMs || bucketStart > endMs) continue;
    total += v;
  }

  return { count: total, state: store };
}

export function compact(store: EventStore, cfg: FactorConfig): EventStore {
  const now = cfg.now ?? Date.now;
  const nowMs = now();
  const data = { ...store.data };
  const tiers = generateTiers(cfg);

  // For each tier, migrate fully expired buckets to the next tier
  for (let i = 0; i < tiers.length; i++) {
    const tier = tiers[i];
    const nextTier = tiers[i + 1];
    const keys = Object.keys(data).filter((k) => k.includes(`|${tier.id}|`));

    for (const key of keys) {
      const bucketSize = tier.bucketSizeMs;
      const bucketStart = parseBucketFromKey(key);
      if (bucketStart === undefined) continue;
      const bucketEnd = bucketStart + bucketSize - 1;
      const retentionMs = tier.retentionMs;
      const retainAfter = nowMs - retentionMs + 1;
      const fullyExpired = bucketEnd < retainAfter;

      if (fullyExpired) {
        const count = data[key] ?? 0;
        delete data[key];
        if (nextTier) {
          const parentStart = alignToBucketStart(
            bucketStart,
            nextTier.bucketSizeMs,
          );
          const stateKey = parseStateFromKey(key) ?? "default";
          const parentKey = keyFor(nextTier.id, stateKey, parentStart);
          data[parentKey] = (data[parentKey] ?? 0) + count;
        }
        // If no next tier, we drop it permanently
      }
    }
  }

  return { ...store, data, lastCompactionMs: nowMs };
}

export function clear(store: EventStore): EventStore {
  return { ...store, data: {} };
}
