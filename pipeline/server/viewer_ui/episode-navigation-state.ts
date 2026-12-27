export type EpisodeNavigationStorage = Pick<Storage, "getItem" | "setItem">;

const PAGE_PREFIX = "bp-viewer-episode-page:v1:";
const SCROLL_PREFIX = "bp-viewer-episode-scroll:v1:";

interface StoredEpisodePage {
  episode: number;
  page: number;
}

interface StoredEpisodeScroll {
  episode?: number;
  scrollTop?: number;
  episodes?: Record<string, number>;
}

const MAX_SCROLL_HISTORY = 500;

function pageKey(repoId: string) {
  return `${PAGE_PREFIX}${repoId}`;
}

function scrollKey(repoId: string, showFlaggedOnly: boolean) {
  return `${SCROLL_PREFIX}${repoId}:${showFlaggedOnly ? "flagged" : "all"}`;
}

function positiveInteger(value: unknown): number | null {
  const number = Number(value);
  return Number.isInteger(number) && number > 0 ? number : null;
}

function readStoredEpisodePage(
  storage: EpisodeNavigationStorage | null,
  repoId: string,
): StoredEpisodePage | null {
  if (!storage) return null;
  try {
    const value = JSON.parse(storage.getItem(pageKey(repoId)) || "null");
    const page = positiveInteger(value?.page);
    const episode = Number(value?.episode);
    if (page === null || !Number.isInteger(episode) || episode < 0) return null;
    return { episode, page };
  } catch {
    return null;
  }
}

export function pageForEpisode(
  episodeId: number,
  episodes: readonly number[],
  pageSize: number,
): number | null {
  const index = episodes.indexOf(episodeId);
  return index === -1 ? null : Math.floor(index / pageSize) + 1;
}

export function initialEpisodePage(
  storage: EpisodeNavigationStorage | null,
  repoId: string,
  episodes: readonly number[],
  episodeId: number,
  pageSize: number,
): number {
  const totalPages = Math.max(1, Math.ceil(episodes.length / pageSize));
  const stored = readStoredEpisodePage(storage, repoId);
  if (stored?.episode === episodeId) {
    return Math.min(stored.page, totalPages);
  }
  return pageForEpisode(episodeId, episodes, pageSize) ?? 1;
}

export function writeEpisodePage(
  storage: EpisodeNavigationStorage | null,
  repoId: string,
  page: number,
  episodeId: number,
) {
  if (!storage || positiveInteger(page) === null) return;
  try {
    storage.setItem(
      pageKey(repoId),
      JSON.stringify({ episode: episodeId, page }),
    );
  } catch {
    // Navigation must keep working when browser storage is unavailable.
  }
}

export function readEpisodeScroll(
  storage: EpisodeNavigationStorage | null,
  repoId: string,
  showFlaggedOnly: boolean,
  episodeId: number,
): number | null {
  if (!storage) return null;
  try {
    const value = JSON.parse(
      storage.getItem(scrollKey(repoId, showFlaggedOnly)) || "null",
    ) as StoredEpisodeScroll | null;
    if (!value || typeof value !== "object") return null;
    const saved = value.episodes?.[String(episodeId)];
    if (typeof saved === "number" && Number.isFinite(saved) && saved >= 0) {
      return saved;
    }
    if (value.episode !== episodeId) return null;
    return typeof value.scrollTop === "number" &&
      Number.isFinite(value.scrollTop) &&
      value.scrollTop >= 0
      ? value.scrollTop
      : null;
  } catch {
    return null;
  }
}

export function writeEpisodeScroll(
  storage: EpisodeNavigationStorage | null,
  repoId: string,
  showFlaggedOnly: boolean,
  scrollTop: number,
  episodeId: number,
) {
  if (!storage || !Number.isFinite(scrollTop) || scrollTop < 0) return;
  try {
    let value: StoredEpisodeScroll | null = null;
    try {
      value = JSON.parse(
        storage.getItem(scrollKey(repoId, showFlaggedOnly)) || "null",
      ) as StoredEpisodeScroll | null;
    } catch {
      value = null;
    }
    const episodes: Record<string, number> = {};
    if (value?.episodes && typeof value.episodes === "object") {
      for (const [key, saved] of Object.entries(value.episodes)) {
        if (Number.isFinite(saved) && saved >= 0) episodes[key] = saved;
      }
    } else if (
      Number.isInteger(value?.episode) &&
      typeof value?.episode === "number" &&
      typeof value?.scrollTop === "number" &&
      Number.isFinite(value?.scrollTop) &&
      value.scrollTop >= 0
    ) {
      episodes[String(value.episode)] = value.scrollTop;
    }
    const key = String(episodeId);
    delete episodes[key];
    episodes[key] = Math.round(scrollTop);
    const keys = Object.keys(episodes);
    for (let index = 0; index < keys.length - MAX_SCROLL_HISTORY; index += 1) {
      delete episodes[keys[index]];
    }
    storage.setItem(
      scrollKey(repoId, showFlaggedOnly),
      JSON.stringify({ episodes }),
    );
  } catch {
    // Navigation must keep working when browser storage is unavailable.
  }
}
