/**
 * Real-browser regressions for the built-in Viewer against synthetic fixtures.
 *
 * Start tests/fixtures/viewer_fixture_server.py separately and point
 * VIEWER_BASE_URL at it (default http://127.0.0.1:18892). Requires
 * playwright-core and a Chrome/Chromium binary.
 */
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright-core");

const BASE = (process.env.VIEWER_BASE_URL || "http://127.0.0.1:18892").replace(
  /\/$/,
  "",
);
const CHROME =
  process.env.CHROME_BIN ||
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const ARTIFACTS = process.env.VIEWER_ARTIFACTS || "";
const CAMERAS = {
  head: "observation.images.head",
  left: "observation.images.left_wrist",
};
const FIXTURE_UNAVAILABLE = [
  /\/api\/instructions\//,
  /\/api\/episode-scores\//,
  /\/api\/subtask-review\//,
];
const FIXTURE_DATASETS = [
  "v2_1",
  "v3_cross_shard",
  "v3_long",
  "v3_missing_first",
  "v3_no_signal",
  "v3_recycle",
  "v3_two_cam",
];

function fixtureUnavailable(text) {
  return FIXTURE_UNAVAILABLE.some((pattern) => pattern.test(text));
}

async function openPage(browser, url) {
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1000 },
  });
  const page = await context.newPage();
  const state = { errors: [], failed: [], documents: [] };
  page.on("pageerror", (error) => state.errors.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (
      message.type() === "error" &&
      !message.text().includes("Failed to load resource")
    ) {
      state.errors.push(`console: ${message.text()}`);
    }
  });
  page.on("request", (request) => {
    if (request.resourceType() === "document") state.documents.push(request.url());
  });
  page.on("requestfailed", (request) => {
    if (
      !fixtureUnavailable(request.url()) &&
      request.failure()?.errorText !== "net::ERR_ABORTED"
    ) {
      state.failed.push(
        `${request.method()} ${request.url()} ${request.failure()?.errorText}`,
      );
    }
  });
  page.on("response", (response) => {
    if (
      response.status() >= 400 &&
      !fixtureUnavailable(response.url()) &&
      !response.url().endsWith("/favicon.ico")
    ) {
      const line = `${response.status()} ${response.request().method()} ${response.url()}`;
      state.failed.push(line);
      if (
        (response.headers()["content-type"] || "").includes("application/json")
      ) {
        void response
          .json()
          .then((payload) => {
            if (payload?.detail) {
              const index = state.failed.indexOf(line);
              if (index >= 0) {
                state.failed[index] = `${line} :: ${payload.detail}`;
              }
            }
          })
          .catch(() => {});
      }
    }
  });
  if (url) await page.goto(url, { waitUntil: "domcontentloaded", timeout: 60000 });
  return { context, page, state };
}

async function waitForEpisode(page, dataset, episode, options = {}) {
  const { requireVideos = true, allowChartError = false } = options;
  await page.waitForFunction(
    ({ dataset, episode }) => {
      if (!location.pathname.endsWith(`/bp/${dataset}/episode_${episode}`)) {
        return false;
      }
      const text = document.body.innerText;
      return new RegExp(`EPISODE\\s*·\\s*${episode}\\b`).test(text);
    },
    { dataset, episode },
    { timeout: 30000 },
  );
  if (requireVideos) {
    await page.waitForFunction(
      () => {
        const videos = [...document.querySelectorAll("video")];
        if (!videos.length) return false;
        const ready = videos.filter((video) => video.readyState >= 2);
        if (ready.length === videos.length) return true;
        return (
          document.querySelectorAll(".camera-status-error").length > 0 &&
          videos.some((video) => video.readyState >= 2)
        );
      },
      null,
      { timeout: 20000 },
    );
  }
  if (!allowChartError) {
    await page.waitForFunction(
      () =>
        !!document.querySelector(".signal-explorer") &&
        !document.querySelector(".signal-explorer .signal-error"),
      null,
      { timeout: 20000 },
    );
  }
  await page.waitForTimeout(350);
}

async function videoStates(page) {
  return page.evaluate(() => {
    const canvas = document.createElement("canvas");
    canvas.width = 320;
    canvas.height = 180;
    const context = canvas.getContext("2d");
    const decode = (video) => {
      context.drawImage(video, 0, 0, 320, 180);
      const pixels = context.getImageData(0, 0, 320, 180).data;
      let code = 0;
      for (let bit = 0; bit < 16; bit += 1) {
        const index = (148 * 320 + (bit * 20 + 8)) * 4;
        const luminance =
          pixels[index] + pixels[index + 1] + pixels[index + 2];
        if (luminance > 382) code |= 1 << bit;
      }
      return { episode: code >> 12, frame: code & 0xfff };
    };
    return [...document.querySelectorAll("video")].map((video) => ({
      src: video.currentSrc || video.querySelector("source")?.src || "",
      readyState: video.readyState,
      duration: video.duration,
      currentTime: video.currentTime,
      paused: video.paused,
      error: video.error?.code ?? null,
      width: video.videoWidth,
      height: video.videoHeight,
      decoded: video.readyState >= 2 ? decode(video) : null,
    }));
  });
}

function findVideo(videos, cameraKey) {
  const matches = videos.filter((video) => video.src.includes(cameraKey));
  assert.equal(matches.length, 1, `expected one ${cameraKey} video`);
  return matches[0];
}

function assertFrame(video, episode, frame, tolerance, label) {
  assert.ok(video.decoded, `${label} has no decoded frame`);
  assert.equal(
    video.decoded.episode,
    episode,
    `${label} presented episode ${video.decoded.episode}, expected ${episode}`,
  );
  assert.ok(
    Math.abs(video.decoded.frame - frame) <= tolerance,
    `${label} presented frame ${video.decoded.frame}, expected ${frame} ±${tolerance}`,
  );
}

function assertNoAlerts(page) {
  return page.evaluate(() =>
    [...document.querySelectorAll('[role="alert"]')]
      .map((node) => node.innerText.trim())
      .filter(
        (text) =>
          text &&
          !text.includes("LeTools Python"),
      ),
  );
}

async function assertClean(state, page, label) {
  assert.deepEqual(state.errors, [], `${label} page errors`);
  assert.deepEqual(state.failed, [], `${label} failed requests`);
  const alerts = await assertNoAlerts(page);
  assert.deepEqual(alerts, [], `${label} unexpected alerts`);
}

async function playPause(page, milliseconds) {
  await page.locator('button[title^="播放"]').click();
  await page.waitForTimeout(milliseconds);
  await page.locator('button[title^="暂停"]').click();
  await page.waitForTimeout(250);
}

async function gotoEpisode(page, state, dataset, episode, query = "") {
  await page.goto(`${BASE}/bp/${dataset}/episode_${episode}${query}`, {
    waitUntil: "domcontentloaded",
    timeout: 60000,
  });
  await waitForEpisode(page, dataset, episode);
}

async function fixtureControl(dataset, action) {
  const response = await fetch(`${BASE}/__fixtures__/${dataset}/${action}`, {
    method: "POST",
  });
  assert.equal(
    response.status,
    200,
    `fixture control ${action} ${dataset} returned ${response.status}`,
  );
  return response.json();
}

async function restoreFixturePreviews() {
  for (const dataset of FIXTURE_DATASETS) {
    await fixtureControl(dataset, "restore");
  }
}

async function waitForEpisodeReady(page, dataset, episode) {
  await page.waitForFunction(
    ({ dataset, episode }) => {
      if (!location.pathname.endsWith(`/bp/${dataset}/episode_${episode}`)) {
        return false;
      }
      if (
        !new RegExp(`EPISODE\\s*·\\s*${episode}\\b`).test(
          document.body.innerText,
        )
      ) {
        return false;
      }
      const videos = [...document.querySelectorAll("video")];
      if (
        videos.length < 2 ||
        !videos.every((video) => video.readyState >= 2)
      ) {
        return false;
      }
      return (
        document.querySelectorAll(".signal-grid .recharts-wrapper").length >=
          2 &&
        !document.querySelector(".signal-explorer .signal-error")
      );
    },
    { dataset, episode },
    { timeout: 20000 },
  );
  await page.waitForTimeout(80);
}

async function waitForDecodedEpisode(page, dataset, episode) {
  await waitForEpisodeReady(page, dataset, episode);
  await page.waitForFunction(
    (episode) => {
      const videos = [...document.querySelectorAll("video")];
      if (videos.length < 2) return false;
      const canvas = document.createElement("canvas");
      canvas.width = 320;
      canvas.height = 180;
      const context = canvas.getContext("2d");
      return videos.every((video) => {
        context.drawImage(video, 0, 0, 320, 180);
        const pixels = context.getImageData(0, 0, 320, 180).data;
        let code = 0;
        for (let bit = 0; bit < 16; bit += 1) {
          const index = (148 * 320 + (bit * 20 + 8)) * 4;
          const luminance =
            pixels[index] + pixels[index + 1] + pixels[index + 2];
          if (luminance > 382) code |= 1 << bit;
        }
        return code >> 12 === episode;
      });
    },
    episode,
    { timeout: 15000 },
  );
}

async function suiteV3Shared(browser) {
  const { page, state, context } = await openPage(browser);
  try {
    await gotoEpisode(page, state, "v3_two_cam", 0);
    assert.equal(state.documents.length, 1, "initial document count");
    let videos = await videoStates(page);
    assert.equal(videos.length, 2, "two cameras");
    for (const video of videos) {
      assert.ok(video.readyState >= 2, "video is ready");
      assert.equal(video.width, 320);
      assert.equal(video.height, 180);
      assert.equal(video.paused, true, "starts paused");
    }
    const head = findVideo(videos, CAMERAS.head);
    const left = findVideo(videos, CAMERAS.left);
    assert.ok(Math.abs(head.currentTime) < 0.03, "head starts at zero");
    assert.ok(
      Math.abs(left.currentTime - 7 / 30) < 0.06,
      `left camera offset mapped: ${left.currentTime}`,
    );
    assertFrame(head, 0, 0, 0, "head initial");
    assertFrame(left, 0, 0, 0, "left initial");

    const charts = await page.evaluate(() => ({
      wrappers: document.querySelectorAll(".signal-grid .recharts-wrapper").length,
      lines: document.querySelectorAll(".recharts-line").length,
      tabs: [...document.querySelectorAll('.signal-tabs [role="tab"]')].map(
        (node) => node.textContent?.trim(),
      ),
    }));
    assert.equal(charts.wrappers, 2, "position family has two channel charts");
    assert.equal(charts.lines, 4, "action and state give four lines");
    assert.deepEqual(charts.tabs, ["关节位置", "关节速度", "关节力矩"]);
    await page.getByRole("tab", { name: "关节速度" }).click();
    await page.waitForTimeout(250);
    assert.equal(
      await page.locator(".signal-grid .recharts-wrapper").count(),
      2,
      "velocity family",
    );
    assert.equal(await page.locator(".recharts-line").count(), 2);
    await page.getByRole("tab", { name: "关节位置" }).click();
    await page.waitForTimeout(250);
    await assertClean(state, page, "v3_two_cam initial");

    await playPause(page, 700);
    videos = await videoStates(page);
    const playedHead = findVideo(videos, CAMERAS.head);
    const playedLeft = findVideo(videos, CAMERAS.left);
    assert.equal(playedHead.paused, true);
    assert.equal(playedLeft.paused, true);
    assert.equal(playedHead.decoded.episode, 0);
    assert.equal(playedLeft.decoded.episode, 0);
    assert.ok(playedHead.decoded.frame >= 5, "head advanced during playback");
    assert.ok(
      Math.abs(playedHead.decoded.frame - playedLeft.decoded.frame) <= 2,
      `camera frames aligned: ${playedHead.decoded.frame} vs ${playedLeft.decoded.frame}`,
    );
    assert.ok(
      Math.abs(
        playedLeft.currentTime -
          playedHead.currentTime -
          7 / 30,
      ) < 0.15,
      "media times keep per-camera offset",
    );

    await page.locator('button[title="Jump forward 5 seconds"]').click();
    await page.waitForTimeout(250);
    await page.locator('button[title="Jump forward 5 seconds"]').click();
    await page.waitForTimeout(350);
    const max = await page
      .locator('input[aria-label="Seek video"]')
      .getAttribute("max");
    assert.ok(Math.abs(Number(max) - 59 / 30) < 0.02, `last frame max ${max}`);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 59, 0, "last frame head");
    assertFrame(findVideo(videos, CAMERAS.left), 0, 59, 0, "last frame left");
    await playPause(page, 700);
    videos = await videoStates(page);
    const loopHead = findVideo(videos, CAMERAS.head);
    const loopLeft = findVideo(videos, CAMERAS.left);
    assert.equal(loopHead.decoded.episode, 0, "loop stays in episode 0");
    assert.equal(loopLeft.decoded.episode, 0, "left loop stays in episode 0");
    assert.ok(loopHead.decoded.frame < 55, `loop restarted: ${loopHead.decoded.frame}`);
    assert.ok(
      Math.abs(loopHead.decoded.frame - loopLeft.decoded.frame) <= 2,
      "loop keeps cameras aligned",
    );
    await assertClean(state, page, "v3_two_cam playback");

    await gotoEpisode(page, state, "v3_two_cam", 0, "?t=1.5");
    await page.waitForTimeout(400);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 45, 1, "t=1.5 head");
    assertFrame(findVideo(videos, CAMERAS.left), 0, 45, 1, "t=1.5 left");
    const sliderValue = await page
      .locator('input[aria-label="Seek video"]')
      .inputValue();
    assert.ok(Math.abs(Number(sliderValue) - 1.5) < 0.05, `t=1.5 slider ${sliderValue}`);

    const nav = await page.locator('nav[aria-label="数据集导航"]').first();
    const documentsBeforeSwitch = state.documents.length;
    await nav.evaluate((node) => {
      node.dataset.keep = "1";
    });
    await page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisode(page, "v3_two_cam", 1);
    const sameNav = await page.evaluate(
      () =>
        document.querySelector('nav[aria-label="数据集导航"]')?.dataset.keep ===
        "1",
    );
    assert.equal(sameNav, true, "dataset sidebar DOM node is preserved");
    assert.equal(
      state.documents.length,
      documentsBeforeSwitch,
      "switching episodes is SPA-only",
    );
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 1, 0, 0, "episode 1 head");
    assertFrame(findVideo(videos, CAMERAS.left), 1, 0, 0, "episode 1 left");
    assert.equal(
      await page.locator(".signal-grid .recharts-wrapper").count(),
      2,
      "charts restored after switch",
    );
    assert.equal(await page.locator(".recharts-line").count(), 4);
    await assertClean(state, page, "v3_two_cam switch");
  } finally {
    await context.close();
  }
}

async function suiteCrossShardAndOrdering(browser) {
  const { page, state, context } = await openPage(browser);
  try {
    await gotoEpisode(page, state, "v3_cross_shard", 2);
    let videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 2, 0, 0, "shard 1 episode 2");
    assertFrame(findVideo(videos, CAMERAS.left), 2, 0, 0, "shard 1 left episode 2");

    let release;
    const gate = new Promise((resolve) => {
      release = resolve;
    });
    let markDelayed;
    const delayedStarted = new Promise((resolve) => {
      markDelayed = resolve;
    });
    const routePattern = /\/data\/chunk-000\/file-000\.parquet$/;
    let delayed = 0;
    await page.route(routePattern, async (route) => {
      delayed += 1;
      markDelayed();
      await gate;
      await route.continue();
    });
    try {
      await page.locator('a[href="./episode_1"]').first().click();
      await Promise.race([
        delayedStarted,
        new Promise((_, reject) =>
          setTimeout(
            () => reject(new Error("episode 1 parquet request did not start")),
            5000,
          ),
        ),
      ]);
      await page.locator('a[href="./episode_2"]').first().click();
      await waitForEpisode(page, "v3_cross_shard", 2);
      release();
      await page.waitForTimeout(900);
    } finally {
      release();
      await page.unroute(routePattern).catch(() => {});
    }
    assert.ok(
      page.url().endsWith("/bp/v3_cross_shard/episode_2"),
      "late response does not override the latest episode",
    );
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 2, 0, 0, "ordering head");
    assertFrame(findVideo(videos, CAMERAS.left), 2, 0, 0, "ordering left");
    assert.ok(delayed >= 1, "delayed request was exercised");

    await page.locator('a[href="./episode_3"]').first().click();
    await waitForEpisode(page, "v3_cross_shard", 3);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 3, 0, 0, "episode 3");
    await page.locator('a[href="./episode_0"]').first().click();
    await waitForEpisode(page, "v3_cross_shard", 0);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "episode 0");
    assert.equal(state.documents.length, 1);

    await page.locator('a[href="./episode_1"]').first().click();
    await page.locator('a[href="./episode_2"]').first().click();
    await page.locator('a[href="./episode_0"]').first().click();
    await waitForEpisode(page, "v3_cross_shard", 0);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "rapid switch");
    assert.equal(state.documents.length, 1);

    await page.evaluate(() => {
      history.pushState({}, "", "/bp/v3_cross_shard/episode_99");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    await page.waitForTimeout(1200);
    assert.ok(
      page.url().endsWith("/bp/v3_cross_shard/episode_0"),
      `out-of-range navigation reverted: ${page.url()}`,
    );
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "out-of-range recovery");

    await page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisode(page, "v3_cross_shard", 1);
    await page.locator('a[href="./episode_2"]').first().click();
    await waitForEpisode(page, "v3_cross_shard", 2);
    await page.goBack();
    await waitForEpisode(page, "v3_cross_shard", 1);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 1, 0, 0, "history back");
    await page.goForward();
    await waitForEpisode(page, "v3_cross_shard", 2);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 2, 0, 0, "history forward");
    assert.equal(state.documents.length, 1, "history uses SPA navigation");
    await assertClean(state, page, "cross shard");
  } finally {
    await context.close();
  }
}

async function suiteV2(browser) {
  const { page, state, context } = await openPage(browser);
  try {
    await gotoEpisode(page, state, "v2_1", 0);
    let videos = await videoStates(page);
    assert.equal(videos.length, 2);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "v2 episode 0 head");
    assertFrame(findVideo(videos, CAMERAS.left), 0, 0, 0, "v2 episode 0 left");
    assert.equal(await page.locator(".recharts-line").count(), 4);
    await playPause(page, 600);
    videos = await videoStates(page);
    const head = findVideo(videos, CAMERAS.head);
    const left = findVideo(videos, CAMERAS.left);
    assert.equal(head.decoded.episode, 0);
    assert.equal(left.decoded.episode, 0);
    assert.ok(head.decoded.frame >= 4);
    assert.ok(Math.abs(head.decoded.frame - left.decoded.frame) <= 2);

    await page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisode(page, "v2_1", 1);
    videos = await videoStates(page);
    assertFrame(findVideo(videos, CAMERAS.head), 1, 0, 0, "v2 episode 1 head");
    assertFrame(findVideo(videos, CAMERAS.left), 1, 0, 0, "v2 episode 1 left");
    assert.equal(await page.locator(".recharts-line").count(), 4);
    assert.equal(state.documents.length, 1);
    await assertClean(state, page, "v2.1");
  } finally {
    await context.close();
  }
}

async function suiteEdgeDatasets(browser) {
  let opened = await openPage(browser);
  try {
    await gotoEpisode(opened.page, opened.state, "v3_missing_first", 0);
    let videos = await videoStates(opened.page);
    assertFrame(
      findVideo(videos, CAMERAS.head),
      0,
      0,
      0,
      "missing-first frame 0",
    );
    assert.equal(
      await opened.page.locator(".signal-grid .recharts-wrapper").count(),
      2,
      "missing first sample still yields charts",
    );
    assert.equal(await opened.page.locator(".recharts-line").count(), 4);
    await opened.page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisode(opened.page, "v3_missing_first", 1);
    assert.equal(
      await opened.page.locator(".signal-grid .recharts-wrapper").count(),
      2,
      "second episode keeps charts",
    );
    await assertClean(opened.state, opened.page, "missing first frame");
  } finally {
    await opened.context.close();
  }

  opened = await openPage(browser);
  try {
    await gotoEpisode(opened.page, opened.state, "v3_no_signal", 0);
    await opened.page.waitForFunction(
      () => document.body.innerText.includes("当前 Episode 没有可绘制的数值信号"),
      null,
      { timeout: 20000 },
    );
    await opened.page.waitForTimeout(300);
    assert.equal(await opened.page.locator(".recharts-line").count(), 0);
    let videos = await videoStates(opened.page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "no-signal video");
    await playPause(opened.page, 500);
    videos = await videoStates(opened.page);
    assert.ok(findVideo(videos, CAMERAS.head).decoded.frame > 0);
    await assertClean(opened.state, opened.page, "no signal");
  } finally {
    await opened.context.close();
  }

  opened = await openPage(browser);
  try {
    await gotoEpisode(opened.page, opened.state, "v3_long", 0, "?t=39.5");
    opened.page.once("dialog", (dialog) => dialog.dismiss());
    await opened.page.waitForTimeout(400);
    let videos = await videoStates(opened.page);
    assertFrame(
      findVideo(videos, CAMERAS.head),
      0,
      1185,
      1,
      "long episode 39.5s",
    );
    const max = await opened.page
      .locator('input[aria-label="Seek video"]')
      .getAttribute("max");
    assert.ok(Math.abs(Number(max) - 1199 / 30) < 0.02, `long max ${max}`);
    assert.equal(
      await opened.page.locator(".signal-grid .recharts-wrapper").count(),
      2,
    );
    await opened.page.locator('button[title="Jump forward 5 seconds"]').click();
    await opened.page.waitForTimeout(400);
    videos = await videoStates(opened.page);
    assertFrame(
      findVideo(videos, CAMERAS.head),
      0,
      1199,
      0,
      "long last frame",
    );
    await playPause(opened.page, 700);
    videos = await videoStates(opened.page);
    const looped = findVideo(videos, CAMERAS.head);
    assert.equal(looped.decoded.episode, 0);
    assert.ok(looped.decoded.frame < 60, `long loop restarted: ${looped.decoded.frame}`);
    await assertClean(opened.state, opened.page, "long episode");
  } finally {
    await opened.context.close();
  }
}

async function suiteCameraFailures(browser) {
  let opened = await openPage(browser);
  try {
    let fail = true;
    const pattern = /\/videos\/observation\.images\.left_wrist\//;
    await opened.page.route(pattern, (route) =>
      fail ? route.fulfill({ status: 404, body: "missing" }) : route.continue(),
    );
    await opened.page.goto(`${BASE}/bp/v3_two_cam/episode_0`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await opened.page.waitForFunction(
      () =>
        [...document.querySelectorAll(".camera-view")].some(
          (node) =>
            node.textContent.includes("左腕视角") &&
            node.querySelector(".camera-status-error"),
        ),
      null,
      { timeout: 20000 },
    );
    await waitForEpisode(opened.page, "v3_two_cam", 0, {
      requireVideos: false,
    });
    const panelText = await opened.page
      .locator(".camera-view", { hasText: "左腕视角" })
      .innerText();
    assert.ok(panelText.includes("视频加载失败"), panelText);
    assert.ok(panelText.includes("重试"), panelText);
    const charts = await opened.page
      .locator(".signal-grid .recharts-wrapper")
      .count();
    assert.equal(charts, 2, "charts remain available beside failed camera");
    await playPause(opened.page, 500);
    let videos = await videoStates(opened.page);
    const head = findVideo(videos, CAMERAS.head);
    assert.equal(head.decoded.episode, 0);
    assert.ok(head.decoded.frame >= 3, "healthy camera still plays");
    assert.equal(findVideo(videos, CAMERAS.left).readyState, 0);

    fail = false;
    await opened.page
      .locator(".camera-view", { hasText: "左腕视角" })
      .getByRole("button", { name: "重试" })
      .click();
    await opened.page.waitForFunction(
      () => [...document.querySelectorAll("video")].every((video) => video.readyState >= 2),
      null,
      { timeout: 15000 },
    );
    await opened.page.waitForTimeout(700);
    videos = await videoStates(opened.page);
    const left = findVideo(videos, CAMERAS.left);
    assert.equal(left.decoded.episode, 0);
    assert.ok(
      Math.abs(left.decoded.frame - head.decoded.frame) <= 20 ||
        Math.abs(head.decoded.frame - left.decoded.frame) <= 20,
      "recovered camera is usable",
    );
    await opened.page.unroute(pattern);
    opened.state.failed = opened.state.failed.filter(
      (line) =>
        !(
          line.startsWith("404 ") &&
          line.includes("observation.images.left_wrist")
        ),
    );
    await assertClean(opened.state, opened.page, "camera 404 retry");
  } finally {
    await opened.context.close();
  }

  opened = await openPage(browser);
  try {
    let release;
    const gate = new Promise((resolve) => {
      release = resolve;
    });
    const pattern = /\/videos\/observation\.images\.left_wrist\//;
    let attempt = 0;
    await opened.page.route(pattern, async (route) => {
      attempt += 1;
      if (attempt === 1) {
        await gate;
        try {
          await route.abort("aborted");
        } catch {
          // The request may be cancelled by the retry before the gate opens.
        }
        return;
      }
      await route.continue();
    });
    await opened.page.goto(`${BASE}/bp/v3_two_cam/episode_0`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await opened.page.waitForFunction(
      () =>
        [...document.querySelectorAll(".camera-view")].some(
          (node) =>
            node.textContent.includes("左腕视角") &&
            node.textContent.includes("视频加载超时"),
        ),
      null,
      { timeout: 16000 },
    );
    const stalledText = await opened.page
      .locator(".camera-view", { hasText: "左腕视角" })
      .innerText();
    assert.ok(stalledText.includes("视频加载超时（尚未就绪）"));
    const videos = await videoStates(opened.page);
    const head = findVideo(videos, CAMERAS.head);
    assert.ok(head.readyState >= 2, "other camera ready while one is stalled");
    release();
    await opened.page.waitForTimeout(200);
    await opened.page
      .locator(".camera-view", { hasText: "左腕视角" })
      .getByRole("button", { name: "重试" })
      .click();
    await opened.page.waitForFunction(
      () => [...document.querySelectorAll("video")].every((video) => video.readyState >= 2),
      null,
      { timeout: 15000 },
    );
    await opened.page.unroute(pattern);
    await assertClean(opened.state, opened.page, "camera stall retry");
  } finally {
    await opened.context.close();
  }
}

async function suiteChartFailure(browser) {
  const opened = await openPage(browser);
  try {
    const pattern = /\/data\/chunk-000\/file-000\.parquet$/;
    await opened.page.route(pattern, (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/octet-stream",
        body: Buffer.from("not a parquet file"),
      }),
    );
    await opened.page.goto(`${BASE}/bp/v3_two_cam/episode_0`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await opened.page.waitForFunction(
      () =>
        !!document.querySelector(".signal-explorer .signal-error") &&
        document.querySelector(".signal-explorer .signal-error").innerText.includes(
          "曲线暂不可用",
        ),
      null,
      { timeout: 25000 },
    );
    const errorText = await opened.page
      .locator(".signal-explorer .signal-error")
      .innerText();
    assert.ok(errorText.includes("data/chunk-000/file-000.parquet"), errorText);
    await opened.page.waitForFunction(
      () =>
        [...document.querySelectorAll("video")].filter(
          (video) => video.readyState >= 2,
        ).length === 2,
      null,
      { timeout: 20000 },
    );
    const videos = await videoStates(opened.page);
    assertFrame(findVideo(videos, CAMERAS.head), 0, 0, 0, "bad parquet head");
    assertFrame(findVideo(videos, CAMERAS.left), 0, 0, 0, "bad parquet left");
    await playPause(opened.page, 500);
    assert.ok(
      findVideo(await videoStates(opened.page), CAMERAS.head).decoded.frame > 0,
      "videos still play while charts fail",
    );
    await opened.page.unroute(pattern);
    await opened.page.reload({ waitUntil: "domcontentloaded" });
    await waitForEpisode(opened.page, "v3_two_cam", 0);
    assert.equal(
      await opened.page.locator(".signal-grid .recharts-wrapper").count(),
      2,
      "charts recover after repair",
    );
    await assertClean(opened.state, opened.page, "chart failure");
  } finally {
    await opened.context.close();
  }
}

async function suiteRateLimitBackoff(browser) {
  const opened = await openPage(browser);
  try {
    const pattern =
      /\/_data\/bp\/v3_two_cam\/resolve\/main\/data\/chunk-000\/file-000\.parquet/;
    let hits = 0;
    let limited = 0;
    let passedThrough = 0;
    await opened.page.route(pattern, async (route) => {
      hits += 1;
      if (limited < 2) {
        limited += 1;
        await route.fulfill({
          status: 429,
          contentType: "application/json",
          headers: { "retry-after": "0" },
          body: JSON.stringify({ detail: "请求过于频繁，请稍后重试" }),
        });
        return;
      }
      passedThrough += 1;
      await route.continue();
    });
    await opened.page.goto(`${BASE}/bp/v3_two_cam/episode_0`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await waitForEpisode(opened.page, "v3_two_cam", 0);
    await opened.page.waitForFunction(
      () => document.querySelectorAll(".signal-grid .recharts-wrapper").length >= 2,
      null,
      { timeout: 20000 },
    );
    assert.equal(limited, 2, "two rate-limited responses were injected");
    assert.ok(passedThrough >= 1, "rate-limited reads were retried to success");
    assert.equal(hits, limited + passedThrough, "every hit is accounted for");
    const injected = opened.state.failed.filter((line) => line.startsWith("429 "));
    assert.equal(injected.length, 2, `injected 429 responses: ${injected.join(" | ")}`);
    opened.state.failed = opened.state.failed.filter(
      (line) => !line.startsWith("429 "),
    );
    const banner = await opened.page.evaluate(() =>
      document.body.innerText.includes("请求过于频繁"),
    );
    assert.equal(banner, false, "rate limit banner clears after retry succeeds");
    await assertClean(opened.state, opened.page, "rate limit backoff");
  } finally {
    await opened.context.close();
  }
}

async function suiteRecycle(browser) {
  const opened = await openPage(browser);
  try {
    await gotoEpisode(opened.page, opened.state, "v3_recycle", 0);
    assert.equal(
      await opened.page.locator('a[href="./episode_1"]').count(),
      0,
      "trashed episode is not linked",
    );
    await opened.page.evaluate(() => {
      history.pushState({}, "", "/bp/v3_recycle/episode_1");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    await opened.page.waitForTimeout(1300);
    assert.ok(
      opened.page.url().endsWith("/bp/v3_recycle/episode_0"),
      `trashed SPA navigation reverted: ${opened.page.url()}`,
    );
    const videos = await videoStates(opened.page);
    assertFrame(
      findVideo(videos, CAMERAS.head),
      0,
      0,
      0,
      "trashed recovery",
    );
    await opened.page.goto(`${BASE}/bp/v3_recycle/episode_1`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    assert.ok(opened.page.url().endsWith("/bp/v3_recycle/trash"));
    assert.ok((await opened.page.locator("body").innerText()).includes("回收站"));
    await assertClean(opened.state, opened.page, "recycle");
  } finally {
    await opened.context.close();
  }
}

async function suiteRepeatedSwitching(browser) {
  const opened = await openPage(browser);
  const { page, state, context } = opened;
  try {
    await gotoEpisode(page, state, "v3_two_cam", 0);
    await page
      .locator('nav[aria-label="数据集导航"]')
      .first()
      .evaluate((node) => {
        node.dataset.keep = "1";
      });
    const client = await context.newCDPSession(page);
    await client.send("Performance.enable");
    const metrics = async () =>
      Object.fromEntries(
        (await client.send("Performance.getMetrics")).metrics.map((metric) => [
          metric.name,
          metric.value,
        ]),
      );
    const collectGarbage = async () => {
      await client.send("HeapProfiler.collectGarbage");
      await page.waitForTimeout(100);
    };
    await collectGarbage();
    const before = await metrics();
    const liveBefore = await page.evaluate(
      () => document.querySelectorAll("*").length,
    );
    const order = [1, 2, 0];
    for (let index = 0; index < 30; index += 1) {
      const episode = order[index % order.length];
      await page.locator(`a[href="./episode_${episode}"]`).first().click();
      await waitForEpisodeReady(page, "v3_two_cam", episode);
    }
    await collectGarbage();
    const after = await metrics();
    const liveAfter = await page.evaluate(
      () => document.querySelectorAll("*").length,
    );
    assert.equal(state.documents.length, 1, "30 switches stay SPA-only");
    const dom = await page.evaluate(() => ({
      navKept:
        document.querySelector('nav[aria-label="数据集导航"]')?.dataset.keep ===
        "1",
      videos: document.querySelectorAll("video").length,
      preloads: document.querySelectorAll(
        'link[rel="preload"][as="video"]',
      ).length,
      dialogs: document.querySelectorAll(
        '[role="dialog"][aria-modal="true"]',
      ).length,
    }));
    assert.equal(dom.navKept, true, "sidebar DOM node stays connected");
    assert.equal(dom.videos, 2, "video elements stay bounded");
    assert.equal(dom.dialogs, 0, "no full-screen loading dialog after switch");
    assert.ok(dom.preloads <= 8, `preload links bounded: ${dom.preloads}`);
    assert.ok(after.Documents <= 1, `documents bounded: ${after.Documents}`);
    assert.ok(
      liveAfter <= liveBefore + 80,
      `live DOM grew ${liveBefore} -> ${liveAfter}`,
    );
    assert.ok(
      after.Nodes <= before.Nodes + 400,
      `retained DOM nodes grew ${before.Nodes} -> ${after.Nodes}`,
    );
    assert.ok(
      after.JSEventListeners <= before.JSEventListeners + 120,
      `retained listeners grew ${before.JSEventListeners} -> ${after.JSEventListeners}`,
    );
    assert.ok(
      after.JSHeapUsedSize <=
        before.JSHeapUsedSize * 2 + 32 * 1024 * 1024,
      `JS heap grew ${before.JSHeapUsedSize} -> ${after.JSHeapUsedSize}`,
    );

    let releaseGuard;
    const guard = new Promise((resolve) => {
      releaseGuard = resolve;
    });
    const guardPattern = /\/api\/recycle\/v3_two_cam$/;
    await page.route(guardPattern, async (route) => {
      await guard;
      await route.continue();
    });
    await page.locator('a[href="./episode_1"]').first().click();
    await page.waitForTimeout(200);
    const mid = await page.evaluate(() => ({
      dialogs: document.querySelectorAll(
        '[role="dialog"][aria-modal="true"]',
      ).length,
      kept:
        document.querySelector('nav[aria-label="数据集导航"]')?.dataset.keep ===
        "1",
      status:
        document.querySelector('.viewer-main [role="status"]')?.textContent ||
        "",
      inert: document.querySelector(".viewer-main [inert]") !== null,
      paused: [...document.querySelectorAll("video")].every(
        (video) => video.paused,
      ),
    }));
    assert.equal(mid.dialogs, 0, "switch has no full-screen loading overlay");
    assert.equal(mid.kept, true, "sidebar stays connected while switching");
    assert.ok(
      mid.status.includes("正在切换到 Episode 1"),
      `switch status: ${mid.status}`,
    );
    assert.equal(mid.inert, true, "episode content is locked while switching");
    assert.equal(mid.paused, true, "old media pauses immediately on switch");
    releaseGuard();
    await waitForEpisodeReady(page, "v3_two_cam", 1);
    await page.unroute(guardPattern);

    // Per-episode sidebar scroll is remembered when returning to an episode.
    let nav = page.locator('nav[aria-label="数据集导航"]').first();
    await nav.evaluate((node) => {
      node.style.maxHeight = "180px";
    });
    await page.waitForTimeout(100);
    await nav.evaluate((node) => {
      node.scrollTop = 60;
      node.dispatchEvent(new Event("scroll"));
    });
    await page.waitForTimeout(150);
    const scrollBefore = await nav.evaluate((node) => node.scrollTop);
    assert.ok(scrollBefore >= 30, `fixture sidebar scrollable: ${scrollBefore}`);
    // Avoid Playwright scrolling the link into view and overwriting the
    // per-episode scroll value we are trying to verify.
    await page
      .locator('a[href="./episode_0"]')
      .first()
      .evaluate((node) => node.click());
    await waitForEpisodeReady(page, "v3_two_cam", 0);
    await page
      .locator('a[href="./episode_1"]')
      .first()
      .evaluate((node) => node.click());
    await waitForEpisodeReady(page, "v3_two_cam", 1);
    nav = page.locator('nav[aria-label="数据集导航"]').first();
    const scrollAfter = await nav.evaluate((node) => node.scrollTop);
    assert.ok(
      Math.abs(scrollAfter - scrollBefore) <= 2,
      `sidebar scroll restored: ${scrollBefore} -> ${scrollAfter}`,
    );

    // Flag filter persists across episode switches without remounting the shell.
    const flagEpisode = async (episode) => {
      const row = page.locator("nav li", {
        has: page.locator(`a[href="./episode_${episode}"]`),
      });
      await row.locator('button[title="标记"]').click();
    };
    await flagEpisode(0);
    await flagEpisode(1);
    const filterButton = page.getByRole("button", { name: /已标记 · 2/ });
    await filterButton.click();
    await page.waitForFunction(
      () =>
        document.querySelectorAll('nav li:has(a[href^="./episode_"])')
          .length === 2,
      null,
      { timeout: 5000 },
    );
    await page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisodeReady(page, "v3_two_cam", 1);
    assert.equal(
      await page.locator('nav li:has(a[href^="./episode_"])').count(),
      2,
      "flagged filter stays active after switch",
    );
    assert.equal(
      await page
        .locator('nav[aria-label="数据集导航"]')
        .first()
        .evaluate((node) => node.dataset.keep === "1"),
      true,
    );
    await page.getByRole("button", { name: /已标记 · 2/ }).click();
    await page.waitForFunction(
      () =>
        document.querySelectorAll('nav li:has(a[href^="./episode_"])')
          .length === 3,
      null,
      { timeout: 5000 },
    );
    await assertClean(state, page, "30 episode switches");
  } finally {
    await context.close();
  }
}

async function suitePreviewLifecycle(browser) {
  const opened = await openPage(browser);
  const { page, state, context } = opened;
  try {
    await gotoEpisode(page, state, "v3_two_cam", 0);

    // Rating writes are isolated per episode code.
    await page
      .locator('.bp-rating-panel button[aria-label="3 分"]')
      .click();
    await page.waitForFunction(
      () =>
        document
          .querySelector(".bp-rating-panel .bp-rating-status")
          ?.textContent?.includes("已保存 · 3 分"),
      null,
      { timeout: 10000 },
    );
    await page.locator('a[href="./episode_1"]').first().click();
    await waitForEpisodeReady(page, "v3_two_cam", 1);
    await page
      .locator('.bp-rating-panel button[aria-label="1 分"]')
      .click();
    await page.waitForFunction(
      () =>
        document
          .querySelector(".bp-rating-panel .bp-rating-status")
          ?.textContent?.includes("已保存 · 1 分"),
      null,
      { timeout: 10000 },
    );
    for (const [episode, score] of [
      [0, 3],
      [1, 1],
    ]) {
      const response = await fetch(
        `${BASE}/api/episode-ratings/v3_two_cam/${episode}`,
      );
      assert.equal(response.status, 200);
      const payload = await response.json();
      assert.equal(
        payload.rating.score,
        score,
        `rating write target for episode ${episode}`,
      );
    }
    await page.locator('a[href="./episode_0"]').first().click();
    await waitForEpisodeReady(page, "v3_two_cam", 0);
    await page.waitForFunction(
      () =>
        document
          .querySelector(".bp-rating-panel .bp-rating-status")
          ?.textContent?.includes("已评分 · 3 分"),
      null,
      { timeout: 10000 },
    );

    // Asset generation change: stale 409 blocks the switch and locks writes.
    await fixtureControl("v3_two_cam", "invalidate");
    await page.locator('a[href="./episode_2"]').first().click();
    await page.waitForFunction(
      () => document.body.innerText.includes("数据集资产已更新"),
      null,
      { timeout: 12000 },
    );
    let blocked = await page.evaluate(() => ({
      inert: document.querySelector(".viewer-main [inert]") !== null,
      paused: [...document.querySelectorAll("video")].every(
        (video) => video.paused,
      ),
      banner:
        document.querySelector('.viewer-main [role="alert"]')?.textContent ||
        "",
    }));
    assert.equal(blocked.inert, true, "stale preview locks the content");
    assert.equal(blocked.paused, true, "stale preview pauses old media");
    assert.ok(
      blocked.banner.includes("数据集资产已更新"),
      `stale banner: ${blocked.banner}`,
    );
    await fixtureControl("v3_two_cam", "restore");
    await page
      .locator('.viewer-main [role="alert"]')
      .getByRole("button", { name: "重试" })
      .click();
    await waitForDecodedEpisode(page, "v3_two_cam", 2);
    assert.equal(
      await page.evaluate(() => document.body.innerText.includes("数据集资产已更新")),
      false,
      "banner clears after restore",
    );

    // Expired preview: 404 surfaces the reopen guidance and can be retried.
    await fixtureControl("v3_two_cam", "expire");
    await page.locator('a[href="./episode_0"]').first().click();
    await page.waitForFunction(
      () => document.body.innerText.includes("预览已过期或不存在"),
      null,
      { timeout: 12000 },
    );
    blocked = await page.evaluate(() => ({
      inert: document.querySelector(".viewer-main [inert]") !== null,
      paused: [...document.querySelectorAll("video")].every(
        (video) => video.paused,
      ),
    }));
    assert.equal(blocked.inert, true, "expired preview locks the content");
    assert.equal(blocked.paused, true, "expired preview pauses old media");
    await fixtureControl("v3_two_cam", "restore");
    await page
      .locator('.viewer-main [role="alert"]')
      .getByRole("button", { name: "重试" })
      .click();
    await waitForDecodedEpisode(page, "v3_two_cam", 0);

    // Mid-session asset change detected by a panel fetch, not a navigation.
    await fixtureControl("v3_two_cam", "invalidate");
    await page.getByRole("tab", { name: "Statistics" }).click();
    await page.waitForFunction(
      () => document.body.innerText.includes("数据集资产已更新"),
      null,
      { timeout: 12000 },
    );
    blocked = await page.evaluate(() => ({
      inert: document.querySelector(".viewer-main [inert]") !== null,
      paused: [...document.querySelectorAll("video")].every(
        (video) => video.paused,
      ),
    }));
    assert.equal(blocked.inert, true, "mid-session stale locks content");
    assert.equal(blocked.paused, true, "mid-session stale pauses media");
    await fixtureControl("v3_two_cam", "restore");
    await page
      .locator('.viewer-main [role="alert"]')
      .getByRole("button", { name: "重试" })
      .click();
    await page.waitForFunction(
      () =>
        !document.body.innerText.includes("数据集资产已更新") &&
        document.querySelector(".viewer-main [inert]") === null,
      null,
      { timeout: 15000 },
    );
    await page.getByRole("tab", { name: "Episodes", exact: true }).click();
    await waitForEpisodeReady(page, "v3_two_cam", 0);
    state.failed = state.failed.filter(
      (line) => {
        const summary = line.split(" :: ", 1)[0];
        return !(
          /^(404|409) /.test(summary) &&
          /(\/bp\/v3_two_cam\/|\/_data\/bp\/v3_two_cam\/|\/api\/recycle\/v3_two_cam$)/.test(
            summary,
          )
        );
      },
    );
    state.errors = state.errors.filter(
      (line) =>
        !(
          line.includes("Error loading episode data") &&
          line.includes("409")
        ),
    );
    await assertClean(state, page, "preview lifecycle");
  } finally {
    try {
      await fetch(`${BASE}/__fixtures__/v3_two_cam/restore`, {
        method: "POST",
      });
    } catch {
      // Preserve the original test failure if fixture cleanup cannot run.
    }
    await context.close();
  }
}

async function suiteTabsBatchAndCamera(browser) {
  const opened = await openPage(browser);
  const { page, state, context } = opened;
  try {
    await gotoEpisode(page, state, "v3_two_cam", 0);
    const tabMarkers = [
      ["Statistics", /Dataset Statistics|Total Frames/i],
      ["Filtering", /Filtering/],
      ["Frames", /Frame|Camera|FPS/i],
      ["Action Insights", /Action Insights/i],
      ["Annotations", /标注|Annotation|Episode/i],
    ];
    for (const [tab, marker] of tabMarkers) {
      await page.getByRole("tab", { name: tab, exact: true }).click();
      await page.waitForFunction(
        (source) => {
          const pattern = new RegExp(source, "i");
          return (
            pattern.test(document.body.innerText) &&
            !document.querySelector('[role="dialog"][aria-modal="true"]')
          );
        },
        marker.source,
        { timeout: 20000 },
      );
      if (tab === "Frames") {
        await page.waitForFunction(
          () => {
            const videos = [...document.querySelectorAll("video")];
            return (
              videos.length > 0 &&
              videos.every(
                (video) =>
                  video.readyState >= 2 &&
                  video.error === null &&
                  video.currentTime > 0,
              )
            );
          },
          null,
          { timeout: 20000 },
        );
        await page.waitForTimeout(300);
        const thumbnail = await page.evaluate(() => {
          const video = document.querySelector("video");
          if (!video) return null;
          const canvas = document.createElement("canvas");
          canvas.width = 32;
          canvas.height = 32;
          const context = canvas.getContext("2d");
          context.drawImage(video, 0, 0, 32, 32);
          const pixels = context.getImageData(0, 0, 32, 32).data;
          let sum = 0;
          for (let index = 0; index < pixels.length; index += 4) {
            sum += pixels[index] + pixels[index + 1] + pixels[index + 2];
          }
          return sum / (32 * 32 * 3);
        });
        assert.ok(
          thumbnail !== null && thumbnail > 2,
          `frame thumbnail renders non-blank pixels (mean=${thumbnail})`,
        );
      }
      await page.waitForTimeout(350);
    }
    const doctorReport = await fetch(
      `${BASE}/_data/doctor/report.json?dataset=bp%2Fv3_two_cam`,
    );
    await page.getByRole("tab", { name: "Doctor", exact: true }).click();
    const iframe = page.locator('iframe[title="lerobot-doctor"]');
    await iframe.waitFor({ state: "visible", timeout: 10000 });
    const src = await iframe.getAttribute("src");
    assert.equal(
      src,
      "/_data/doctor/?dataset=bp%2Fv3_two_cam",
      `doctor iframe src ${src}`,
    );
    const frameBody = page.frameLocator('iframe[title="lerobot-doctor"]').locator("body");
    if (doctorReport.status === 200) {
      await frameBody.waitFor({ timeout: 30000 });
      await page.waitForFunction(
        () => {
          const node = document.querySelector('iframe[title="lerobot-doctor"]');
          try {
            return node?.contentDocument?.body?.innerText.includes(
              "LeRobot Doctor",
            );
          } catch {
            return false;
          }
        },
        null,
        { timeout: 30000 },
      );
    } else {
      assert.ok([502, 503].includes(doctorReport.status));
      await frameBody.waitFor({ timeout: 15000 });
      const text = await frameBody.innerText();
      assert.ok(
        text.includes("LeTools") || text.includes("letools"),
        `doctor unavailable reason: ${text.slice(0, 200)}`,
      );
    }

    await page.getByRole("tab", { name: "Episodes", exact: true }).click();
    await waitForEpisodeReady(page, "v3_two_cam", 0);
    await page.locator('button[title="Enlarge"]').first().click();
    await page.waitForFunction(
      () => document.querySelectorAll(".camera-view-enlarged").length === 1,
      null,
      { timeout: 5000 },
    );
    await page.locator('button[title="Minimize"]').first().click();
    const leftPanel = page.locator(".camera-view", { hasText: "左腕视角" });
    await leftPanel.locator('button[title="Hide Video"]').click();
    await page.waitForFunction(
      () => document.querySelectorAll("video").length === 1,
      null,
      { timeout: 5000 },
    );
    await playPause(page, 450);
    await page.getByRole("button", { name: /Show hidden · 1/ }).click();
    await page
      .getByRole("button", { name: /observation\.images\.left_wrist/ })
      .click();
    await page.waitForFunction(
      () =>
        document.querySelectorAll("video").length === 2 &&
        [...document.querySelectorAll("video")].every(
          (video) => video.readyState >= 2,
        ),
      null,
      { timeout: 15000 },
    );
    await playPause(page, 450);
    const videos = await videoStates(page);
    const headVideo = findVideo(videos, CAMERAS.head);
    const leftVideo = findVideo(videos, CAMERAS.left);
    assert.equal(headVideo.decoded.episode, 0);
    assert.equal(leftVideo.decoded.episode, 0);
    assert.ok(
      Math.abs(headVideo.decoded.frame - leftVideo.decoded.frame) <= 2,
      `restored camera aligns: ${headVideo.decoded.frame} vs ${leftVideo.decoded.frame}`,
    );

    await page.goto(`${BASE}/bp/v3_two_cam/batch`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await page.waitForFunction(
      () => document.querySelectorAll(".batch-card").length > 0,
      null,
      { timeout: 20000 },
    );
    const cardCount = await page.locator(".batch-card").count();
    assert.equal(cardCount, 3, "fixture batch shows all three episodes");
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll(".batch-card video")].every(
          (video) => video.readyState >= 2,
        ),
      null,
      { timeout: 20000 },
    );
    await page.getByRole("button", { name: "▶ 全部播放" }).click();
    await page.waitForTimeout(600);
    await page.getByRole("button", { name: "Ⅱ 全部暂停" }).click();
    await page.waitForTimeout(150);
    const batchPaused = await page.evaluate(() =>
      [...document.querySelectorAll(".batch-card video")].every(
        (video) => video.paused,
      ),
    );
    assert.equal(batchPaused, true, "batch pause stops every video");
    await page
      .locator('select[aria-label="统一视频视角"]')
      .selectOption("observation.images.left_wrist");
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll(".batch-card video")].length > 0 &&
        [...document.querySelectorAll(".batch-card video")].every(
          (video) =>
            video.readyState >= 2 &&
            (video.currentSrc || video.src).includes("left_wrist"),
        ),
      null,
      { timeout: 20000 },
    );
    await assertClean(state, page, "tabs, batch and camera controls");
  } finally {
    await context.close();
  }
}

async function suiteMediaContract() {
  const dataset = "v3_no_signal";
  const mediaPath =
    "videos/observation.images.head/chunk-000/file-000.mp4";
  const prefixes = [
    `${BASE}/_data/bp/${dataset}/resolve/main/${mediaPath}`,
    `${BASE}/bp/${dataset}/resolve/main/${mediaPath}`,
  ];
  const fullResponse = await fetch(prefixes[0]);
  assert.equal(fullResponse.status, 200);
  assert.equal(fullResponse.headers.get("accept-ranges"), "bytes");
  assert.ok(
    fullResponse.headers.get("content-type").startsWith("video/mp4"),
  );
  const full = Buffer.from(await fullResponse.arrayBuffer());
  assert.ok(full.length > 1024, `video bytes ${full.length}`);
  assert.equal(
    Number(fullResponse.headers.get("content-length")),
    full.length,
  );

  for (const url of prefixes) {
    const head = await fetch(url, { method: "HEAD" });
    assert.equal(head.status, 200);
    assert.equal(Number(head.headers.get("content-length")), full.length);
    assert.equal((await head.arrayBuffer()).byteLength, 0);

    const partial = await fetch(url, {
      headers: { Range: "bytes=100-199" },
    });
    assert.equal(partial.status, 206);
    assert.equal(
      partial.headers.get("content-range"),
      `bytes 100-199/${full.length}`,
    );
    assert.equal(Number(partial.headers.get("content-length")), 100);
    assert.deepEqual(
      Buffer.from(await partial.arrayBuffer()),
      full.subarray(100, 200),
    );

    const headPartial = await fetch(url, {
      method: "HEAD",
      headers: { Range: "bytes=100-199" },
    });
    assert.equal(headPartial.status, 206);
    assert.equal(Number(headPartial.headers.get("content-length")), 100);
    assert.equal((await headPartial.arrayBuffer()).byteLength, 0);

    const suffix = await fetch(url, { headers: { Range: "bytes=-16" } });
    assert.equal(suffix.status, 206);
    assert.deepEqual(
      Buffer.from(await suffix.arrayBuffer()),
      full.subarray(full.length - 16),
    );
    const openEnded = await fetch(url, {
      headers: { Range: `bytes=${full.length - 10}-` },
    });
    assert.equal(openEnded.status, 206);
    assert.deepEqual(
      Buffer.from(await openEnded.arrayBuffer()),
      full.subarray(full.length - 10),
    );
    for (const range of [
      `bytes=${full.length}-`,
      "bytes=0-1,4-5",
      "bytes=abc",
      "bytes=10-5",
    ]) {
      const invalid = await fetch(url, { headers: { Range: range } });
      assert.equal(invalid.status, 416, `range ${range}`);
      assert.equal(
        invalid.headers.get("content-range"),
        `bytes */${full.length}`,
        `range ${range} content-range`,
      );
    }
  }

  const pretty = await fetch(`${BASE}/bp/v3_cross_shard`);
  const redirect = await fetch(`${BASE}/bp/v3_cross_shard`, {
    redirect: "manual",
  });
  assert.equal(redirect.status, 307);
  assert.equal(redirect.headers.get("location"), "/bp/v3_cross_shard/episode_0");
  assert.ok(pretty.status === 200 || pretty.ok, "dataset redirect reachable");
  const outOfRange = await fetch(`${BASE}/bp/v3_cross_shard/episode_99`, {
    redirect: "manual",
  });
  assert.equal(outOfRange.status, 303);
  assert.equal(outOfRange.headers.get("location"), "/bp/v3_cross_shard/trash");

  const manifest = await fetch(`${BASE}/_viewer/manifest.json`);
  assert.equal(manifest.status, 200);
  const manifestPayload = await manifest.json();
  assert.ok(manifestPayload.files["index.html"]);
  assert.equal((await fetch(`${BASE}/_viewer/unknown.js`)).status, 404);

  // Preview lifecycle over real HTTP: expired 404, stale generation 409.
  const crossMedia = `${BASE}/_data/bp/v3_cross_shard/resolve/main/${mediaPath}`;
  await fixtureControl("v3_cross_shard", "expire");
  const expired = await fetch(crossMedia);
  assert.equal(expired.status, 404);
  const expiredBody = await expired.json();
  assert.ok(expiredBody.detail.includes("预览已过期"));
  await fixtureControl("v3_cross_shard", "restore");
  await fixtureControl("v3_cross_shard", "invalidate");
  const stale = await fetch(crossMedia);
  assert.equal(stale.status, 409);
  const staleBody = await stale.json();
  assert.ok(staleBody.detail.includes("数据集资产已更新"));
  await fixtureControl("v3_cross_shard", "restore");
  assert.equal((await fetch(crossMedia)).status, 200);

  // Rating conflicts and origin checks use real FastAPI routes.
  const currentResponse = await fetch(
    `${BASE}/api/episode-ratings/v2_1/0`,
  );
  assert.equal(currentResponse.status, 200);
  const current = await currentResponse.json();
  const nextRevision = current.rating.revision;
  const writeHeaders = {
    "Content-Type": "application/json",
    Origin: BASE,
  };
  const saved = await fetch(`${BASE}/api/episode-ratings/v2_1/0`, {
    method: "PUT",
    headers: writeHeaders,
    body: JSON.stringify({
      score: 2,
      revision: nextRevision,
      generation: current.generation,
    }),
  });
  assert.equal(saved.status, 200);
  const savedPayload = await saved.json();
  assert.equal(savedPayload.rating.score, 2);
  assert.equal(savedPayload.rating.revision, nextRevision + 1);
  const conflict = await fetch(`${BASE}/api/episode-ratings/v2_1/0`, {
    method: "PUT",
    headers: writeHeaders,
    body: JSON.stringify({
      score: 0,
      revision: nextRevision,
      generation: current.generation,
    }),
  });
  assert.equal(conflict.status, 409);
  assert.ok((await conflict.json()).detail.includes("评分已被更新"));
  const staleGeneration = await fetch(
    `${BASE}/api/episode-ratings/v2_1/0`,
    {
      method: "PUT",
      headers: writeHeaders,
      body: JSON.stringify({
        score: 0,
        revision: nextRevision + 1,
        generation: current.generation + 9,
      }),
    },
  );
  assert.equal(staleGeneration.status, 409);
  assert.ok(
    (await staleGeneration.json()).detail.includes("Episode 编号已更新"),
  );
  const crossOrigin = await fetch(`${BASE}/api/episode-ratings/v2_1/0`, {
    method: "PUT",
    headers: {
      "Content-Type": "application/json",
      Origin: "http://example.invalid",
    },
    body: JSON.stringify({
      score: 0,
      revision: nextRevision + 1,
      generation: current.generation,
    }),
  });
  assert.equal(crossOrigin.status, 403);
  assert.ok((await crossOrigin.json()).detail.includes("拒绝跨站评分请求"));
  const verified = await (
    await fetch(`${BASE}/api/episode-ratings/v2_1/0`)
  ).json();
  assert.equal(verified.rating.score, 2);
  assert.equal(verified.rating.revision, nextRevision + 1);
  const unknownRating = await fetch(
    `${BASE}/api/episode-ratings/unregistered/0`,
  );
  assert.equal(unknownRating.status, 404);
}

async function main() {
  const browser = await chromium.launch({ headless: true, executablePath: CHROME });
  const suites = [
    ["v3 shared shard and playback", suiteV3Shared],
    ["cross-shard, ordering and history", suiteCrossShardAndOrdering],
    ["v2.1 single-file episodes", suiteV2],
    ["missing-first, no-signal and long episodes", suiteEdgeDatasets],
    ["camera failure, stall and retry", suiteCameraFailures],
    ["chart failure isolation", suiteChartFailure],
    ["rate limit bounded backoff", suiteRateLimitBackoff],
    ["recycle navigation guard", suiteRecycle],
    ["30 switches, scroll and filter persistence", suiteRepeatedSwitching],
    ["preview lifecycle, locks and retries", suitePreviewLifecycle],
    ["tabs, Doctor, batch and camera controls", suiteTabsBatchAndCamera],
    ["FastAPI Range, HEAD, 416 and conflict contract", suiteMediaContract],
  ];
  const failures = [];
  try {
    for (const [name, suite] of suites) {
      const started = Date.now();
      try {
        await restoreFixturePreviews();
        if (name.startsWith("FastAPI Range")) {
          await suite();
        } else {
          await suite(browser);
        }
        console.log(`PASS: ${name} (${Date.now() - started} ms)`);
      } catch (error) {
        failures.push({ name, error });
        console.error(`FAIL: ${name}: ${error.message}`);
        if (ARTIFACTS) {
          fs.mkdirSync(ARTIFACTS, { recursive: true });
          const file = path.join(
            ARTIFACTS,
            `viewer-regression-${name.replace(/[^a-z0-9]+/gi, "-")}.png`,
          );
          console.error(`  artifact: ${file}`);
        }
      }
    }
  } finally {
    await browser.close();
  }
  if (failures.length) {
    console.error(`${failures.length} viewer browser suite(s) failed`);
    process.exitCode = 1;
  } else {
    console.log("PASS: all viewer browser regressions");
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
