import { flagStorageKey, readFlags, remapFlags } from "./batch-preview-model";

export type CleanupState = {
  cleanup_generation: number;
  cleanup_history: {
    id: string;
    from: number;
    to: number;
    mapping: Record<string, number>;
  }[];
};
export type FilterCriteria = {
  sourceFilter?: string;
  histograms?: Record<string, { min: number; max: number }>;
  cardMetrics?: Record<string, string>;
  fingerprint?: {
    clusterMode?: string;
    maxZ?: number;
    flaggedClusters?: number[];
  };
  frameDrop?: {
    mode?: "camera" | "sensor" | "alignment" | "trajectory";
    xMax?: number;
    yMax?: number;
  };
};
export type Snapshot = {
  version: 2;
  generation: number | null;
  flags: number[];
  notice: string;
  criteria?: FilterCriteria;
  // Retain ambiguous records for recovery, but never display them on new IDs.
  unmapped?: { generation: number | null; flags: number[] };
};
export type RemoteFlagSnapshot = {
  exists?: boolean;
  version?: number;
  generation?: number | null;
  flags?: number[];
  notice?: string;
  criteria?: FilterCriteria;
  unmapped?: { generation: number | null; flags: number[] } | null;
  seeded?: boolean;
  updated_at?: number;
};
type StorageIO = Pick<Storage, "getItem" | "setItem">;
const unavailable =
  "浏览器存储不可用，待检查标记仅在本页保留；跨标签同步已暂停";

function normalizeCriteria(raw: unknown): FilterCriteria {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  return raw as FilterCriteria;
}

function sameSnapshot(a: Snapshot, b: Snapshot): boolean {
  if (a.generation !== b.generation || a.notice !== b.notice) return false;
  if (a.flags.length !== b.flags.length) return false;
  for (let i = 0; i < a.flags.length; i++) {
    if (a.flags[i] !== b.flags[i]) return false;
  }
  if (JSON.stringify(a.criteria || {}) !== JSON.stringify(b.criteria || {})) {
    return false;
  }
  const au = a.unmapped ?? null;
  const bu = b.unmapped ?? null;
  if (au === null && bu === null) return true;
  if (au === null || bu === null) return false;
  if (au.generation !== bu.generation || au.flags.length !== bu.flags.length)
    return false;
  for (let i = 0; i < au.flags.length; i++) {
    if (au.flags[i] !== bu.flags[i]) return false;
  }
  return true;
}

/** One atomic record binds flags and filter criteria to their numbering generation. IO is injectable. */
export class ReviewFlagStore {
  readonly key: string;
  private current: Snapshot = {
    version: 2,
    generation: null,
    flags: [],
    notice: "",
    criteria: {},
  };
  private dirty = false;
  private ioError = "";
  private observed: string | null | undefined;

  constructor(
    private storage: StorageIO,
    private repoId: string,
    private notify: () => void,
  ) {
    this.key = flagStorageKey(repoId).replace(":v1:", ":v2:");
  }

  get flags() {
    return new Set(this.current.flags);
  }
  get criteria(): FilterCriteria {
    return normalizeCriteria(this.current.criteria);
  }
  get persisted() {
    return !this.dirty;
  }
  get error() {
    return [this.current.notice, this.ioError].filter(Boolean).join("；");
  }
  snapshot(): Snapshot {
    return {
      ...this.current,
      flags: [...this.current.flags],
      criteria: normalizeCriteria(this.current.criteria),
      ...(this.current.unmapped
        ? {
            unmapped: {
              generation: this.current.unmapped.generation,
              flags: [...this.current.unmapped.flags],
            },
          }
        : {}),
    };
  }

  private read(): Snapshot {
    const raw = this.storage.getItem(this.key);
    this.observed = raw;
    if (raw) {
      const value = JSON.parse(raw);
      if (
        value?.version !== 2 ||
        !(
          value.generation === null ||
          (Number.isSafeInteger(value.generation) && value.generation >= 0)
        ) ||
        !Array.isArray(value.flags)
      )
        throw new Error("Invalid review flags");
      return {
        ...value,
        flags: [...readFlags(JSON.stringify(value.flags))],
        notice: typeof value.notice === "string" ? value.notice : "",
        criteria: normalizeCriteria(value.criteria),
      };
    }
    return {
      version: 2,
      generation: null,
      flags: [...readFlags(this.storage.getItem(flagStorageKey(this.repoId)))],
      notice: "",
      criteria: {},
    };
  }

  refresh() {
    if (this.dirty) return;
    try {
      const next = this.read();
      if (
        this.current.generation !== null &&
        next.generation !== null &&
        next.generation < this.current.generation
      )
        return;
      this.current = next;
      this.ioError = "";
    } catch {
      this.ioError = unavailable;
    }
    this.notify();
  }

  /** Adopt a newer server-persisted snapshot without clobbering dirty local edits or regressing generation. */
  applyRemote(remote: RemoteFlagSnapshot): boolean {
    if (this.dirty) return false;
    const remoteGen =
      remote.generation === null || remote.generation === undefined
        ? null
        : Number.isSafeInteger(remote.generation) && remote.generation >= 0
          ? remote.generation
          : null;
    if (
      this.current.generation !== null &&
      remoteGen !== null &&
      remoteGen < this.current.generation
    ) {
      return false;
    }
    const nextFlags = [
      ...readFlags(
        JSON.stringify(Array.isArray(remote.flags) ? remote.flags : []),
      ),
    ].sort((a, b) => a - b);
    const nextCriteria =
      remote.criteria !== undefined
        ? normalizeCriteria(remote.criteria)
        : normalizeCriteria(this.current.criteria);
    const next: Snapshot = {
      version: 2,
      generation: remoteGen !== null ? remoteGen : this.current.generation,
      flags: nextFlags,
      notice: typeof remote.notice === "string" ? remote.notice : "",
      criteria: nextCriteria,
      ...(remote.unmapped && Array.isArray(remote.unmapped.flags)
        ? {
            unmapped: {
              generation:
                remote.unmapped.generation === null ||
                (Number.isSafeInteger(remote.unmapped.generation) &&
                  remote.unmapped.generation >= 0)
                  ? remote.unmapped.generation
                  : null,
              flags: [
                ...readFlags(JSON.stringify(remote.unmapped.flags)),
              ].sort((a, b) => a - b),
            },
          }
        : {}),
    };
    const changed = !sameSnapshot(this.current, next);
    this.current = next;
    try {
      const raw = JSON.stringify(next);
      this.storage.setItem(this.key, raw);
      this.observed = raw;
      this.ioError = "";
    } catch {
      // Best-effort local cache mirror; server remains authoritative.
    }
    if (changed) this.notify();
    return changed;
  }

  private persist(next: Snapshot) {
    const wasDirty = this.dirty;
    this.current = next;
    this.dirty = true;
    try {
      const remote = this.storage.getItem(this.key);
      if (wasDirty && this.observed !== undefined && remote !== this.observed) {
        this.ioError =
          "其他标签页已修改标记；本页未保存记录仍保留，跨标签同步已暂停，请核对后刷新";
        this.notify();
        return;
      }
      const raw = JSON.stringify(next);
      this.storage.setItem(this.key, raw);
      this.observed = raw;
      this.dirty = false;
      this.ioError = "";
    } catch {
      this.ioError = unavailable;
    }
    this.notify();
  }

  change(
    transform: (previous: Set<number>) => Set<number>,
    clearNotice = false,
  ) {
    this.refresh();
    this.persist({
      ...this.current,
      flags: [...transform(this.flags)].sort((a, b) => a - b),
      ...(clearNotice ? { notice: "", unmapped: undefined, criteria: {} } : {}),
    });
  }

  updateCriteria(updater: (previous: FilterCriteria) => FilterCriteria) {
    this.refresh();
    const prev = normalizeCriteria(this.current.criteria);
    const nextCriteria = normalizeCriteria(updater(prev));
    if (JSON.stringify(prev) === JSON.stringify(nextCriteria)) return;
    this.persist({
      ...this.current,
      criteria: nextCriteria,
    });
  }

  /** False means the response is older than the flags. IO failure stays in memory. */
  sync(cleanup: CleanupState): boolean {
    this.refresh();
    const target = cleanup.cleanup_generation;
    if (
      !Number.isSafeInteger(target) ||
      target < 0 ||
      !Array.isArray(cleanup.cleanup_history)
    )
      throw new Error("清理版本缺失，请更新 Viewer 服务后重试");
    const previous = this.current;
    if (previous.generation !== null && target < previous.generation)
      return false;
    if (previous.generation === target && !this.dirty) return true;
    let generation = previous.generation;
    let flags = this.flags;
    if (generation === null && (target === 0 || !flags.size))
      generation = target;
    const history = [...cleanup.cleanup_history].sort(
      (a, b) => a.from - b.from,
    );
    if (generation !== null) {
      for (const item of history) {
        if (
          item.from === generation &&
          item.to === generation + 1 &&
          item.to <= target
        ) {
          flags = remapFlags(flags, item.mapping);
          generation = item.to;
        }
      }
    }
    if (generation !== target) {
      this.persist({
        ...previous,
        generation: target,
        flags: [],
        unmapped: previous.unmapped || {
          generation: previous.generation,
          flags: previous.flags,
        },
        notice:
          "数据已重编号，但待检查标记的映射历史不完整；原记录已保留，请重新核查并标记",
      });
    } else {
      this.persist({
        ...previous,
        generation: target,
        flags: [...flags].sort((a, b) => a - b),
      });
    }
    return true;
  }
}
