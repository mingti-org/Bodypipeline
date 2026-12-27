import { useSyncExternalStore } from "react";

import {
  createPreviewFetch,
  previewNoticeFor,
  type PreviewNotice,
} from "./preview-session-model";

let current: PreviewNotice | null = null;
let installed = false;
const listeners = new Set<() => void>();

export function getPreviewNotice(): PreviewNotice | null {
  return current;
}

function publish(next: PreviewNotice | null): void {
  if (
    current === next ||
    (current !== null &&
      next !== null &&
      current.status === next.status &&
      current.kind === next.kind &&
      current.detail === next.detail)
  ) {
    return;
  }
  current = next;
  for (const listener of [...listeners]) {
    try {
      listener();
    } catch {
      // A broken subscriber must not prevent other panels from updating.
    }
  }
}

export function clearPreviewNotice(): void {
  publish(null);
}

export function reportPreviewResponse(
  status: number,
  detail: unknown,
  url?: string,
): PreviewNotice | null {
  const notice = previewNoticeFor(status, detail, url);
  if (notice) publish(notice);
  return notice;
}

export function subscribePreviewNotice(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function usePreviewNotice(): PreviewNotice | null {
  return useSyncExternalStore(
    subscribePreviewNotice,
    getPreviewNotice,
    () => null,
  );
}

/**
 * Observe same-origin preview responses without changing status, headers or
 * streaming bodies, and retry idempotent preview reads on 429 with bounded
 * backoff. Only small JSON error responses are cloned to read the lifecycle
 * detail.
 */
export function installPreviewMonitor(): void {
  if (
    installed ||
    typeof window === "undefined" ||
    typeof window.fetch !== "function"
  ) {
    return;
  }
  installed = true;
  const originalFetch = window.fetch.bind(window);
  window.fetch = createPreviewFetch(
    originalFetch,
    (notice) => publish(notice),
  ) as typeof window.fetch;
}
