/**
 * Client-side episode availability checks for SPA navigation.
 *
 * The initial HTML route checks the recycle bin on the server. SPA history
 * changes do not hit that redirect, so every requested episode is checked
 * before its metadata or media is loaded.
 */

export type RecycleStatusLike = {
  total_episodes?: unknown;
  entries?: readonly { episode?: unknown }[];
};

export class EpisodeUnavailableError extends Error {
  readonly reason: "invalid" | "trashed" | "out-of-range";

  constructor(
    message: string,
    reason: "invalid" | "trashed" | "out-of-range",
  ) {
    super(message);
    this.name = "EpisodeUnavailableError";
    this.reason = reason;
  }
}

function episodeNumber(value: unknown): number | null {
  return typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value >= 0
    ? value
    : null;
}

/**
 * Return a user-facing reason when an episode is not available, or null when
 * the status document proves that the target is listed and in range.
 */
export function episodeUnavailableReason(
  status: RecycleStatusLike,
  episodeId: number,
): { reason: "invalid" | "trashed" | "out-of-range"; message: string } | null {
  const target = episodeNumber(episodeId);
  if (target === null) {
    return { reason: "invalid", message: "Episode 编号无效" };
  }
  const total =
    typeof status.total_episodes === "number" &&
    Number.isSafeInteger(status.total_episodes) &&
    status.total_episodes >= 0
      ? status.total_episodes
      : null;
  if (total !== null && target >= total) {
    return {
      reason: "out-of-range",
      message: `Episode ${target} 超出数据集范围（共 ${total} 条）`,
    };
  }
  if (
    Array.isArray(status.entries) &&
    status.entries.some((entry) => episodeNumber(entry.episode) === target)
  ) {
    return {
      reason: "trashed",
      message: `Episode ${target} 已在回收站`,
    };
  }
  return null;
}

function datasetIdForRecycle(repoId: string): string | null {
  if (!repoId.startsWith("bp/")) return null;
  const datasetId = repoId.slice(3);
  return datasetId && !datasetId.includes("/") ? datasetId : null;
}

/**
 * Confirm that a requested episode is still available before loading it.
 * Non-BodyPipeline datasets have no recycle API and only validate their ID.
 */
export async function assertEpisodeAvailable(
  repoId: string,
  episodeId: number,
  signal?: AbortSignal,
): Promise<void> {
  if (episodeNumber(episodeId) === null) {
    throw new EpisodeUnavailableError("Episode 编号无效", "invalid");
  }
  const datasetId = datasetIdForRecycle(repoId);
  if (!datasetId) return;
  const response = await fetch(
    `/api/recycle/${encodeURIComponent(datasetId)}`,
    { cache: "no-store", signal },
  );
  let status: RecycleStatusLike | null = null;
  try {
    status = (await response.json()) as RecycleStatusLike;
  } catch {
    // A non-JSON error still has a useful HTTP status below.
  }
  if (!response.ok) {
    const detail =
      status && typeof status === "object"
        ? (status as { detail?: unknown }).detail
        : undefined;
    throw new Error(
      typeof detail === "string" && detail
        ? detail
        : `回收站状态读取失败（${response.status}）`,
    );
  }
  if (!status || typeof status !== "object") {
    throw new Error("回收站状态返回无效响应");
  }
  const unavailable = episodeUnavailableReason(status, episodeId);
  if (unavailable) {
    throw new EpisodeUnavailableError(unavailable.message, unavailable.reason);
  }
}
