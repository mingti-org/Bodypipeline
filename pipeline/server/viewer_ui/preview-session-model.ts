/**
 * Preview lifecycle rules shared by the built-in Viewer monitor and tests.
 *
 * Only responses whose detail identifies a preview authorization/asset
 * problem may lock the viewer. Ordinary 404/409 responses (for example an
 * unavailable optional capability or a stale rating revision) keep their
 * own panel-level handling.
 */

export type PreviewNoticeKind =
  | "expired"
  | "stale"
  | "forbidden"
  | "rate-limited";

export type PreviewNotice = {
  status: number;
  kind: PreviewNoticeKind;
  detail: string;
};

export const PREVIEW_RATE_LIMIT_RETRIES = 2;
export const DEFAULT_PREVIEW_RETRY_AFTER_MS = 1000;
export const MAX_PREVIEW_RETRY_AFTER_MS = 2000;

const LIFECYCLE_MARKERS = [
  "预览已过期",
  "数据集资产已更新",
  "预览归属不匹配",
  "预览已关闭",
  "请在管理台重新打开预览",
  "请从管理台重新打开",
  "重新打开预览",
] as const;

const PREVIEW_PATH_PREFIXES = [
  "/bp/",
  "/_data/",
  "/api/recycle/",
  "/api/episode-ratings/",
  "/api/episode-scores/",
  "/api/review-flags/",
  "/api/qc-export/",
  "/api/ai-review/",
  "/api/instructions/",
  "/api/subtask-review/",
  "/api/annotation-workbench/",
] as const;

export function isPreviewRequestUrl(url: string): boolean {
  if (!url) return false;
  let pathname: string;
  try {
    pathname = new URL(url, "http://viewer.invalid").pathname;
  } catch {
    return false;
  }
  return PREVIEW_PATH_PREFIXES.some((prefix) => pathname.startsWith(prefix));
}

function lifecycleDetail(detail: unknown): string | null {
  if (typeof detail !== "string") return null;
  const trimmed = detail.trim();
  if (!trimmed) return null;
  if (!LIFECYCLE_MARKERS.some((marker) => trimmed.includes(marker))) {
    return null;
  }
  return trimmed;
}

export function previewNoticeFor(
  status: number,
  detail: unknown,
  url?: string,
): PreviewNotice | null {
  if (!isPreviewRequestUrl(url ?? "")) return null;
  if (status === 429) {
    const message =
      typeof detail === "string" && detail.trim()
        ? detail.trim()
        : "请求过于频繁，请稍后重试";
    return { status, kind: "rate-limited", detail: message };
  }
  if (status !== 403 && status !== 404 && status !== 409) return null;
  const message = lifecycleDetail(detail);
  if (!message) return null;
  return {
    status,
    kind: status === 404 ? "expired" : status === 409 ? "stale" : "forbidden",
    detail: message,
  };
}

/**
 * Convert a Retry-After response header into a bounded retry delay.
 *
 * The server sends delta-seconds. Invalid, missing or non-numeric values use
 * the one-second default; long values are capped so a single 429 can never
 * stall the Viewer for an extended period.
 */
export function previewRetryDelayMs(header: string | null | undefined): number {
  if (header === null || header === undefined) {
    return DEFAULT_PREVIEW_RETRY_AFTER_MS;
  }
  const trimmed = header.trim();
  if (!trimmed) return DEFAULT_PREVIEW_RETRY_AFTER_MS;
  const seconds = Number(trimmed);
  if (!Number.isFinite(seconds) || seconds < 0) {
    return DEFAULT_PREVIEW_RETRY_AFTER_MS;
  }
  return Math.min(MAX_PREVIEW_RETRY_AFTER_MS, Math.round(seconds * 1000));
}

export function isRetryablePreviewMethod(method: string | undefined): boolean {
  const normalized = (method || "GET").toUpperCase();
  return normalized === "GET" || normalized === "HEAD";
}

export type PreviewFetchOptions = {
  maxRetries?: number;
  retryDelay?: (header: string | null | undefined) => number;
  sleep?: (ms: number, signal?: AbortSignal | null) => Promise<void>;
};

type FetchLike = (
  input: RequestInfo | URL,
  init?: RequestInit,
) => Promise<Response>;

function abortError(): Error {
  if (typeof DOMException === "function") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const error = new Error("The operation was aborted.");
  error.name = "AbortError";
  return error;
}

function defaultSleep(ms: number, signal?: AbortSignal | null): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(abortError());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(abortError());
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function requestUrl(input: RequestInfo | URL): string {
  if (typeof input === "string") return input;
  if (input instanceof URL) return input.href;
  return input.url;
}

function requestMethod(
  input: RequestInfo | URL,
  init?: RequestInit,
): string | undefined {
  if (init?.method) return init.method;
  if (typeof Request !== "undefined" && input instanceof Request) {
    return input.method;
  }
  return undefined;
}

function sameOrigin(url: string): boolean {
  if (typeof window === "undefined" || !window.location) return false;
  try {
    return (
      new URL(url, window.location.origin).origin === window.location.origin
    );
  } catch {
    return false;
  }
}

/**
 * Wrap fetch with bounded rate-limit backoff and preview lifecycle reporting.
 *
 * Only idempotent same-origin preview reads (GET/HEAD) are retried on 429.
 * Writes and other API requests are passed through unchanged. The final
 * response is returned untouched so callers still observe status and headers.
 */
export function createPreviewFetch(
  originalFetch: FetchLike,
  publish: (notice: PreviewNotice | null) => void,
  options: PreviewFetchOptions = {},
): FetchLike {
  const maxRetries = Math.max(0, options.maxRetries ?? PREVIEW_RATE_LIMIT_RETRIES);
  const retryDelay = options.retryDelay ?? previewRetryDelayMs;
  const sleep = options.sleep ?? defaultSleep;
  return async (input, init) => {
    const url = requestUrl(input);
    const preview = sameOrigin(url) && isPreviewRequestUrl(url);
    const retryable =
      preview && isRetryablePreviewMethod(requestMethod(input, init));
    const signal =
      init?.signal ??
      (typeof Request !== "undefined" && input instanceof Request
        ? input.signal
        : null);
    let response = await originalFetch(input, init);
    let attempts = 0;
    while (retryable && response.status === 429 && attempts < maxRetries) {
      attempts += 1;
      await sleep(retryDelay(response.headers.get("retry-after")), signal);
      response = await originalFetch(input, init);
    }
    try {
      if (preview && [403, 404, 409, 429].includes(response.status)) {
        let detail: unknown;
        const contentType = response.headers.get("content-type") || "";
        if (contentType.includes("application/json")) {
          try {
            detail = (await response.clone().json())?.detail;
          } catch {
            detail = undefined;
          }
        }
        publish(previewNoticeFor(response.status, detail, url));
      }
    } catch {
      // Monitoring must never break the underlying request.
    }
    return response;
  };
}
