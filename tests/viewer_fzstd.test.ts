import { expect, test } from "bun:test";
import { decompress } from "../pipeline/server/viewer_ui/fzstd.mjs";

test("vendored fzstd decompresses a real zstd frame", () => {
  const compressed = Uint8Array.from(
    atob(
      "KLUv/SCxzQMAkscWGZCpOXAyw7fVwhtpAMmMP5A2l7Yk73V3ZgELgI+v8e/rY0pN9dGu6yNCRfXxnJ76aExNfSylpT5mbTCbhrrGDoGFuB5iaIlTdzBkcFzT6hohuWYWdY0JViE5RQ4EATPLDs8sOzyz7PDMssMzyw7PLDs8s+QOCg==",
    ),
    (char) => char.charCodeAt(0),
  );
  const output = decompress(compressed);
  const parsed = JSON.parse(new TextDecoder().decode(output));
  expect(parsed.frames).toBe(100);
  expect(parsed.fps).toBe(50);
  expect(parsed.codec).toBe("zstd");
  expect(parsed.values).toHaveLength(32);
  expect(parsed.values[7]).toBe(1.75);
});
