import { expect, test } from "bun:test";

import {
  initialEpisodePage,
  pageForEpisode,
  readEpisodeScroll,
  writeEpisodeScroll,
} from "../pipeline/server/viewer_ui/episode-navigation-state";

function storage() {
  const values = new Map<string, string>();
  return {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => {
      values.set(key, value);
    },
  };
}

test("episode page position is stored for the active episode", () => {
  const store = storage();
  expect(pageForEpisode(250, Array.from({ length: 300 }, (_, i) => i), 100)).toBe(
    3,
  );
  expect(initialEpisodePage(store, "bp/demo", [0, 1, 2], 1, 100)).toBe(1);
});

test("sidebar scroll history is restored per episode and per filter mode", () => {
  const store = storage();
  writeEpisodeScroll(store, "bp/demo", false, 60, 1);
  writeEpisodeScroll(store, "bp/demo", false, 180, 0);
  expect(readEpisodeScroll(store, "bp/demo", false, 1)).toBe(60);
  expect(readEpisodeScroll(store, "bp/demo", false, 0)).toBe(180);
  expect(readEpisodeScroll(store, "bp/demo", true, 1)).toBeNull();

  writeEpisodeScroll(store, "bp/demo", true, 24, 1);
  expect(readEpisodeScroll(store, "bp/demo", true, 1)).toBe(24);
  expect(readEpisodeScroll(store, "bp/demo", false, 1)).toBe(60);
});

test("legacy single-episode scroll records remain readable", () => {
  const store = storage();
  store.setItem(
    "bp-viewer-episode-scroll:v1:bp/demo:all",
    JSON.stringify({ episode: 2, scrollTop: 144 }),
  );
  expect(readEpisodeScroll(store, "bp/demo", false, 2)).toBe(144);
  expect(readEpisodeScroll(store, "bp/demo", false, 0)).toBeNull();

  writeEpisodeScroll(store, "bp/demo", false, 72, 0);
  expect(readEpisodeScroll(store, "bp/demo", false, 2)).toBe(144);
  expect(readEpisodeScroll(store, "bp/demo", false, 0)).toBe(72);
});
