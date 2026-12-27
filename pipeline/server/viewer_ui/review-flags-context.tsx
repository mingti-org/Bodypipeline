"use client";

import React, {
  createContext,
  useContext,
  useState,
  useCallback,
  useMemo,
  useEffect,
  useRef,
} from "react";
import {
  ReviewFlagStore,
  type CleanupState,
  type FilterCriteria,
  type RemoteFlagSnapshot,
} from "@/utils/review-flags-store";

type Flags = {
  flagged: Set<number>;
  count: number;
  criteria: FilterCriteria;
  has: (id: number) => boolean;
  toggle: (id: number) => void;
  addMany: (ids: number[]) => void;
  clear: () => void;
  setCriteria: (updater: (previous: FilterCriteria) => FilterCriteria) => void;
  storageError: string;
  syncStatus: string;
  remap: (cleanup: CleanupState) => boolean;
  canReload: () => boolean;
};
const Context = createContext<Flags | undefined>(undefined);
export function useFlaggedEpisodes() {
  const value = useContext(Context);
  if (!value) throw new Error("Missing FlaggedEpisodesProvider");
  return value;
}

function extractDatasetId(repoId: string): string {
  const parts = String(repoId || "").split("/");
  return parts.length > 1 && parts[1] ? parts[1] : repoId;
}

function DatasetFlags({
  repoId,
  children,
}: {
  repoId: string;
  children: React.ReactNode;
}) {
  const [, render] = useState(0);
  const [ready, setReady] = useState(false);
  const [syncStatus, setSyncStatus] = useState("同步中");
  const datasetId = useMemo(() => extractDatasetId(repoId), [repoId]);
  const store = useMemo(
    () =>
      new ReviewFlagStore(
        {
          getItem: (key) => localStorage.getItem(key),
          setItem: (key, value) => localStorage.setItem(key, value),
        },
        repoId,
        () => render((n) => n + 1),
      ),
    [repoId],
  );

  const mutationSeqRef = useRef(0);
  const lastRemoteUpdatedAtRef = useRef(0);
  const cleanupRef = useRef<CleanupState | null>(null);
  const pushingRef = useRef(false);
  const pendingPushRef = useRef(false);
  const criteriaTimerRef = useRef<number | null>(null);
  const unmountedRef = useRef(false);

  const pushToServer = useCallback(() => {
    if (!datasetId || typeof fetch !== "function") return;
    if (criteriaTimerRef.current !== null) {
      window.clearTimeout(criteriaTimerRef.current);
      criteriaTimerRef.current = null;
    }
    if (pushingRef.current) {
      pendingPushRef.current = true;
      return;
    }
    pushingRef.current = true;
    setSyncStatus("同步中");
    const run = async () => {
      try {
        while (!unmountedRef.current) {
          pendingPushRef.current = false;
          const snap = store.snapshot();
          try {
            const res = await fetch(
              `/api/review-flags/${encodeURIComponent(datasetId)}`,
              {
                method: "PUT",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                  version: 2,
                  generation: snap.generation,
                  flags: snap.flags,
                  notice: snap.notice,
                  criteria: snap.criteria ?? {},
                  unmapped: snap.unmapped ?? null,
                  previous_update: lastRemoteUpdatedAtRef.current,
                }),
              },
            );
            if (!res.ok) {
              setSyncStatus(res.status === 409 ? "标记冲突，请刷新" : "未同步");
              break;
            } else {
              const saved = (await res.json()) as RemoteFlagSnapshot;
              if (
                typeof saved?.updated_at === "number" &&
                saved.updated_at > lastRemoteUpdatedAtRef.current
              ) {
                lastRemoteUpdatedAtRef.current = saved.updated_at;
                setSyncStatus("云端同步");
              }
            }
          } catch {
            setSyncStatus("未同步");
          }
          if (!pendingPushRef.current) break;
        }
      } finally {
        pushingRef.current = false;
      }
    };
    void run();
  }, [datasetId, store]);

  const schedulePushToServer = useCallback(() => {
    setSyncStatus("同步中");
    if (criteriaTimerRef.current !== null) {
      window.clearTimeout(criteriaTimerRef.current);
    }
    criteriaTimerRef.current = window.setTimeout(() => {
      criteriaTimerRef.current = null;
      pushToServer();
    }, 250);
  }, [pushToServer]);

  const pullFromServer = useCallback(
    async (isInitial: boolean) => {
      if (!datasetId || typeof fetch !== "function") return;
      if (pushingRef.current || criteriaTimerRef.current !== null) return;
      const seqAtStart = mutationSeqRef.current;
      try {
        const res = await fetch(
          `/api/review-flags/${encodeURIComponent(datasetId)}`,
          { cache: "no-store" },
        );
        if (!res.ok) throw new Error();
        const remote = (await res.json()) as RemoteFlagSnapshot;
        if (
          unmountedRef.current ||
          pushingRef.current ||
          criteriaTimerRef.current !== null ||
          mutationSeqRef.current !== seqAtStart
        ) {
          return;
        }
        if (remote?.exists) {
          const remoteTs =
            typeof remote.updated_at === "number" ? remote.updated_at : 0;
          if (remoteTs > lastRemoteUpdatedAtRef.current) {
            const cleanup = cleanupRef.current;
            if (cleanup && remote.generation != null && remote.generation < cleanup.cleanup_generation) {
              let raw: string | null = null;
              const mapped = new ReviewFlagStore({
                getItem: () => raw,
                setItem: (_, value) => { raw = value; },
              }, repoId, () => {});
              mapped.applyRemote(remote);
              mapped.sync(cleanup);
              store.applyRemote(mapped.snapshot());
              lastRemoteUpdatedAtRef.current = remoteTs;
              pushToServer();
              return;
            }
            store.applyRemote(remote);
            lastRemoteUpdatedAtRef.current = remoteTs;
            setSyncStatus("云端同步");
          }
        } else if (
          isInitial &&
          (store.flags.size > 0 || Object.keys(store.criteria).length > 0)
        ) {
          pushToServer();
        } else if (isInitial) {
          setSyncStatus("云端同步");
        }
      } catch {
        setSyncStatus("未同步");
      }
    },
    [datasetId, repoId, store, pushToServer],
  );

  useEffect(() => {
    unmountedRef.current = false;
    store.refresh();
    setReady(true);
    void pullFromServer(true);

    const onStorage = (event: StorageEvent) => {
      if (event.key === store.key || event.key === null) store.refresh();
    };
    const onFocus = () => {
      void pullFromServer(false);
    };
    const timer = window.setInterval(() => {
      if (
        typeof document === "undefined" ||
        document.visibilityState === "visible"
      ) {
        void pullFromServer(false);
      }
    }, 8000);

    window.addEventListener("storage", onStorage);
    window.addEventListener("focus", onFocus);
    return () => {
      unmountedRef.current = true;
      if (criteriaTimerRef.current !== null) {
        window.clearTimeout(criteriaTimerRef.current);
        criteriaTimerRef.current = null;
      }
      window.clearInterval(timer);
      window.removeEventListener("storage", onStorage);
      window.removeEventListener("focus", onFocus);
    };
  }, [store, pullFromServer]);

  const toggle = useCallback(
    (id: number) => {
      mutationSeqRef.current += 1;
      store.change((previous) => {
        const next = new Set(previous);
        if (next.has(id)) next.delete(id);
        else next.add(id);
        return next;
      });
      pushToServer();
    },
    [store, pushToServer],
  );
  const addMany = useCallback(
    (ids: number[]) => {
      mutationSeqRef.current += 1;
      store.change((previous) => new Set([...previous, ...ids]));
      pushToServer();
    },
    [store, pushToServer],
  );
  const clear = useCallback(() => {
    mutationSeqRef.current += 1;
    store.change(() => new Set(), true);
    pushToServer();
  }, [store, pushToServer]);
  const setCriteria = useCallback(
    (updater: (previous: FilterCriteria) => FilterCriteria) => {
      mutationSeqRef.current += 1;
      store.updateCriteria(updater);
      schedulePushToServer();
    },
    [store, schedulePushToServer],
  );
  const remap = useCallback(
    (cleanup: CleanupState) => {
      cleanupRef.current = cleanup;
      const before = store.snapshot();
      const ok = store.sync(cleanup);
      if (ok && before.generation !== cleanup.cleanup_generation && lastRemoteUpdatedAtRef.current > 0) {
        mutationSeqRef.current += 1;
        pushToServer();
      }
      return ok;
    },
    [store, pushToServer],
  );
  const canReload = useCallback(() => store.persisted, [store]);
  const flagged = store.flags;
  const criteria = store.criteria;
  const value = {
    flagged,
    count: flagged.size,
    criteria,
    has: (id: number) => flagged.has(id),
    toggle,
    addMany,
    clear,
    setCriteria,
    storageError: store.error,
    syncStatus,
    remap,
    canReload,
  };
  return (
    <Context.Provider value={value}>{ready ? children : null}</Context.Provider>
  );
}

export function FlaggedEpisodesProvider({
  repoId,
  children,
}: {
  repoId: string;
  children: React.ReactNode;
}) {
  return (
    <DatasetFlags key={repoId} repoId={repoId}>
      {children}
    </DatasetFlags>
  );
}
