import { expect, test } from "bun:test";
import { episodeUnavailableReason } from "../pipeline/server/viewer_ui/episode-navigation-guard";

test("episode route guard rejects out-of-range, recycled and malformed ids", () => {
  const status = {
    total_episodes: 41,
    entries: [
      { episode: 7, revision: 3 },
      { episode: "not-a-number" },
    ],
  };
  expect(episodeUnavailableReason(status, 0)).toBeNull();
  expect(episodeUnavailableReason(status, 40)).toBeNull();
  expect(episodeUnavailableReason(status, 7)?.reason).toBe("trashed");
  expect(episodeUnavailableReason(status, 41)?.reason).toBe("out-of-range");
  expect(episodeUnavailableReason(status, 9999)?.reason).toBe("out-of-range");
  expect(episodeUnavailableReason(status, -1)?.reason).toBe("invalid");
  expect(episodeUnavailableReason(status, 1.5)?.reason).toBe("invalid");
  expect(episodeUnavailableReason({ entries: [] }, 7)).toBeNull();
  expect(episodeUnavailableReason({}, 7)).toBeNull();
});
