import { expect, test } from "bun:test";

import {
  createPreviewFetch,
  isRetryablePreviewMethod,
  isPreviewRequestUrl,
  previewRetryDelayMs,
  previewNoticeFor,
  type PreviewNotice,
} from "../pipeline/server/viewer_ui/preview-session-model";

test("preview lifecycle details map to explicit notice kinds", () => {
  expect(
    previewNoticeFor(
      404,
      "预览已过期或不存在，请在管理台重新打开",
      "/bp/demo/episode_0",
    ),
  ).toEqual({
    status: 404,
    kind: "expired",
    detail: "预览已过期或不存在，请在管理台重新打开",
  });
  expect(
    previewNoticeFor(
      409,
      "数据集资产已更新，请在管理台重新打开预览",
      "/_data/bp/demo/resolve/main/meta/info.json",
    ),
  ).toEqual({
    status: 409,
    kind: "stale",
    detail: "数据集资产已更新，请在管理台重新打开预览",
  });
  expect(
    previewNoticeFor(403, "预览归属不匹配，请在管理台重新打开", "/bp/demo/episode_0"),
  ).toEqual({
    status: 403,
    kind: "forbidden",
    detail: "预览归属不匹配，请在管理台重新打开",
  });
});

test("ordinary API errors do not lock the whole viewer", () => {
  expect(
    previewNoticeFor(404, "Episode 编号不存在", "/api/episode-ratings/demo/9"),
  ).toBeNull();
  expect(
    previewNoticeFor(409, "评分已被更新，请读取最新评分后重试", "/api/episode-ratings/demo/0"),
  ).toBeNull();
  expect(
    previewNoticeFor(404, "编辑语言指令需要 LeTools Python 环境", "/api/instructions/demo"),
  ).toBeNull();
  expect(previewNoticeFor(409, { detail: "预览已过期" }, "/bp/demo/episode_0")).toBeNull();
  expect(
    previewNoticeFor(409, "数据集资产已更新，请在管理台重新打开预览", "/api/jobs"),
  ).toBeNull();
});

test("rate limiting is scoped to preview resources", () => {
  expect(previewNoticeFor(429, undefined, "/_data/bp/demo/resolve/main/a.mp4")).toEqual({
    status: 429,
    kind: "rate-limited",
    detail: "请求过于频繁，请稍后重试",
  });
  expect(previewNoticeFor(429, "请稍后", "/api/jobs")).toBeNull();
  expect(isPreviewRequestUrl("/api/recycle/demo")).toBe(true);
  expect(isPreviewRequestUrl("/_viewer/assets/index.js")).toBe(false);
  expect(isPreviewRequestUrl("")).toBe(false);
});

test("retry-after parsing is bounded and defaults safely", () => {
  expect(previewRetryDelayMs("1")).toBe(1000);
  expect(previewRetryDelayMs("0")).toBe(0);
  expect(previewRetryDelayMs("0.25")).toBe(250);
  expect(previewRetryDelayMs("30")).toBe(2000);
  expect(previewRetryDelayMs("not-a-number")).toBe(1000);
  expect(previewRetryDelayMs("-1")).toBe(1000);
  expect(previewRetryDelayMs(null)).toBe(1000);
  expect(previewRetryDelayMs(undefined)).toBe(1000);
});

test("only idempotent reads are retried on rate limits", () => {
  expect(isRetryablePreviewMethod("GET")).toBe(true);
  expect(isRetryablePreviewMethod("get")).toBe(true);
  expect(isRetryablePreviewMethod("HEAD")).toBe(true);
  expect(isRetryablePreviewMethod(undefined)).toBe(true);
  expect(isRetryablePreviewMethod("POST")).toBe(false);
  expect(isRetryablePreviewMethod("PUT")).toBe(false);
  expect(isRetryablePreviewMethod("DELETE")).toBe(false);
});

function withViewerOrigin(run: () => Promise<void>): Promise<void> {
  const previous = (globalThis as { window?: unknown }).window;
  (globalThis as { window?: unknown }).window = {
    location: { origin: "http://viewer.test" },
  };
  return run().finally(() => {
    (globalThis as { window?: unknown }).window = previous;
  });
}

function jsonResponse(status: number, body: unknown, headers: Record<string, string> = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

test("bounded backoff retries GET 429 then returns the successful response", () =>
  withViewerOrigin(async () => {
    const notices: (PreviewNotice | null)[] = [];
    const delays: number[] = [];
    let calls = 0;
    const fakeFetch = async () => {
      calls += 1;
      if (calls <= 2) {
        return new Response("slow down", {
          status: 429,
          headers: { "retry-after": "0.5" },
        });
      }
      return new Response("ok", { status: 200 });
    };
    const wrapped = createPreviewFetch(fakeFetch, (notice) => notices.push(notice), {
      sleep: async (ms) => {
        delays.push(ms);
      },
    });
    const response = await wrapped("/_data/bp/demo/resolve/main/a.mp4");
    expect(response.status).toBe(200);
    expect(calls).toBe(3);
    expect(delays).toEqual([500, 500]);
    expect(notices).toEqual([]);
  }));

test("exhausted retries keep the final 429 and publish the rate-limit notice", () =>
  withViewerOrigin(async () => {
    const notices: (PreviewNotice | null)[] = [];
    let calls = 0;
    const fakeFetch = async () => {
      calls += 1;
      return jsonResponse(429, { detail: "请求过于频繁，请稍后重试" });
    };
    const wrapped = createPreviewFetch(fakeFetch, (notice) => notices.push(notice), {
      maxRetries: 2,
      sleep: async () => {},
      retryDelay: () => 1000,
    });
    const response = await wrapped("/api/instructions/demo");
    expect(response.status).toBe(429);
    expect(calls).toBe(3);
    expect(notices).toEqual([
      { status: 429, kind: "rate-limited", detail: "请求过于频繁，请稍后重试" },
    ]);
  }));

test("writes and non-preview requests are never retried", () =>
  withViewerOrigin(async () => {
    const notices: (PreviewNotice | null)[] = [];
    let calls = 0;
    const fakeFetch = async () => {
      calls += 1;
      return jsonResponse(429, { detail: "写请求被限流" });
    };
    const wrapped = createPreviewFetch(fakeFetch, (notice) => notices.push(notice), {
      sleep: async () => {
        throw new Error("writes must not sleep for backoff");
      },
    });
    const rating = await wrapped("/api/episode-ratings/demo/0", {
      method: "PUT",
      body: "{}",
    });
    expect(rating.status).toBe(429);
    expect(calls).toBe(1);
    const jobs = await wrapped("/api/jobs");
    expect(jobs.status).toBe(429);
    expect(calls).toBe(2);
    expect(notices).toEqual([{ status: 429, kind: "rate-limited", detail: "写请求被限流" }]);
  }));

test("backoff does not retry when the caller aborts", () =>
  withViewerOrigin(async () => {
    const notices: (PreviewNotice | null)[] = [];
    const controller = new AbortController();
    let calls = 0;
    const fakeFetch = async () => {
      calls += 1;
      return new Response("limited", { status: 429 });
    };
    const wrapped = createPreviewFetch(fakeFetch, (notice) => notices.push(notice), {
      sleep: async (_ms, signal) => {
        controller.abort();
        expect(signal?.aborted).toBe(true);
        throw new Error("aborted");
      },
    });
    await expect(
      wrapped("/_data/bp/demo/resolve/main/a.mp4", { signal: controller.signal }),
    ).rejects.toThrow("aborted");
    expect(calls).toBe(1);
    expect(notices).toEqual([]);
  }));
