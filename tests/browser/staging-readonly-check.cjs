/**
 * Read-only browser verification for a registered staging dataset.
 *
 * This script only issues GET/HEAD/OPTIONS requests from the browser. It is
 * intended for an isolated staging service and must never be pointed at a
 * production service. Playwright supplies its own context, so sessionStorage
 * preferences from earlier runs do not affect the result.
 */
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright-core");

const BASE = (
  process.env.VIEWER_BASE_URL || "http://127.0.0.1:18881"
).replace(/\/$/, "");
const DATASET = process.env.VIEWER_DATASET || "bp/00000000000000000000000000000001";
const EPISODE_COUNT = Number(process.env.VIEWER_EPISODE_COUNT || 41);
const CHROME =
  process.env.CHROME_BIN ||
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const ARTIFACTS =
  process.env.VIEWER_ARTIFACTS ||
  path.resolve("artifacts/staging-readonly");
const TIMEOUT = Number(process.env.VIEWER_TIMEOUT_MS || 90000);
const READ_ONLY_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

function elapsedSince(started) {
  return Math.round((performance.now() - started) * 10) / 10;
}

async function waitFor(page, label, predicate, arg, options = {}) {
  const started = performance.now();
  try {
    await page.waitForFunction(predicate, arg, {
      timeout: options.timeout || TIMEOUT,
      polling: 100,
    });
  } catch (error) {
    throw new Error(`${label} timed out: ${error.message}`);
  }
  return elapsedSince(started);
}

async function waitForEpisode(page, episode = 0) {
  const started = performance.now();
  await waitFor(
    page,
    `episode ${episode} shell`,
    ({ dataset, episode: target }) => {
      if (!location.pathname.endsWith(`/${dataset}/episode_${target}`)) {
        return false;
      }
      return new RegExp(`EPISODE\\s*·\\s*${target}\\b`, "i").test(
        document.body.innerText,
      );
    },
    { dataset: DATASET, episode },
  );
  await waitFor(
    page,
    `episode ${episode} media and charts`,
    () => {
      const videos = [...document.querySelectorAll("video")];
      return (
        videos.length === 2 &&
        videos.every((video) => video.readyState >= 2) &&
        document.querySelectorAll(".signal-grid .recharts-wrapper").length >= 9
      );
    },
    null,
  );
  return elapsedSince(started);
}

async function collectEpisodeEvidence(page) {
  return page.evaluate(() => {
    const sidebarLinks = [
      ...new Set(
        [...document.querySelectorAll(
          'nav[aria-label="数据集导航"] a[href^="./episode_"]',
        )].map((link) => link.getAttribute("href")),
      ),
    ];
    const rating = document.querySelector(
      '[aria-label^="Episode 0 人工评分"]',
    );
    const videos = [...document.querySelectorAll("video")];
    return {
      pathname: location.pathname,
      title: document.title,
      videos: videos.map((video) => ({
        readyState: video.readyState,
        duration: Number.isFinite(video.duration) ? video.duration : null,
        width: video.videoWidth,
        height: video.videoHeight,
        error: video.error?.code ?? null,
      })),
      signalCharts: document.querySelectorAll(
        ".signal-grid .recharts-wrapper",
      ).length,
      signalLines: document.querySelectorAll(
        ".signal-grid .recharts-line",
      ).length,
      sidebarEpisodes: sidebarLinks.length,
      trimPanel: Boolean(
        document.querySelector('section.bp-trim-panel[aria-label="手动裁剪时间段"]'),
      ),
      ratingText: rating?.textContent?.replace(/\s+/g, " ").trim() || "",
    };
  });
}

async function snapshot(page, name) {
  const file = path.join(ARTIFACTS, `${name}.png`);
  await page.screenshot({ path: file, fullPage: false });
  return file;
}

async function clickTabAndWait(page, tab, label, predicate, evidence) {
  const started = performance.now();
  await page.getByRole("tab", { name: tab, exact: true }).click();
  await waitFor(page, label, predicate, null);
  const details = evidence ? await evidence() : {};
  return {
    tab,
    elapsedMs: elapsedSince(started),
    ...details,
  };
}

async function main() {
  fs.mkdirSync(ARTIFACTS, { recursive: true });
  const startedAt = new Date().toISOString();
  const browser = await chromium.launch({
    headless: true,
    executablePath: CHROME,
  });
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1000 },
  });
  const page = await context.newPage();
  const telemetry = {
    pageErrors: [],
    consoleErrors: [],
    httpErrors: [],
    failedRequests: [],
    nonReadOnlyRequests: [],
    crossOriginRequests: [],
  };
  const selfOrigin = new URL(BASE).origin;

  page.on("pageerror", (error) => {
    telemetry.pageErrors.push(error.message);
  });
  page.on("console", (message) => {
    if (
      message.type() === "error" &&
      !message.text().includes("Failed to load resource")
    ) {
      telemetry.consoleErrors.push(message.text());
    }
  });
  page.on("request", (request) => {
    const method = request.method();
    if (!READ_ONLY_METHODS.has(method)) {
      telemetry.nonReadOnlyRequests.push(`${method} ${request.url()}`);
    }
    const url = new URL(request.url());
    if (url.protocol.startsWith("http") && url.origin !== selfOrigin) {
      telemetry.crossOriginRequests.push(`${method} ${request.url()}`);
    }
  });
  page.on("requestfailed", (request) => {
    if (request.failure()?.errorText !== "net::ERR_ABORTED") {
      telemetry.failedRequests.push(
        `${request.method()} ${request.url()} ${request.failure()?.errorText}`,
      );
    }
  });
  page.on("response", (response) => {
    if (response.status() >= 400) {
      telemetry.httpErrors.push(
        `${response.status()} ${response.request().method()} ${response.url()}`,
      );
    }
  });

  const report = {
    service: BASE,
    dataset: DATASET,
    startedAt,
    artifacts: [],
  };

  try {
    console.log(`[staging] opening ${BASE}/${DATASET}/episode_0`);
    await page.goto(`${BASE}/${DATASET}/episode_0`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    report.initialLoadMs = await waitForEpisode(page, 0);
    report.initial = await collectEpisodeEvidence(page);
    assert.equal(report.initial.videos.length, 2, "two camera videos");
    assert.ok(
      report.initial.videos.every(
        (video) => video.readyState >= 2 && video.error === null,
      ),
      "both videos decode",
    );
    assert.ok(
      report.initial.signalCharts >= 9,
      `expected at least 9 signal charts, got ${report.initial.signalCharts}`,
    );
    assert.ok(
      report.initial.signalLines >= 30,
      `expected at least 30 signal lines, got ${report.initial.signalLines}`,
    );
    assert.equal(
      report.initial.sidebarEpisodes,
      EPISODE_COUNT,
      "registered episodes appear in sidebar",
    );
    assert.equal(report.initial.trimPanel, true, "trim panel is present");
    assert.match(
      report.initial.ratingText,
      /已评分|未评分|评分未读取/,
      "rating panel is present",
    );
    report.artifacts.push(await snapshot(page, "01-episodes"));

    report.tabs = [];
    const framesStarted = performance.now();
    report.tabs.push(
      await clickTabAndWait(
        page,
        "Statistics",
        "statistics loaded",
        () => {
          const text = document.body.innerText;
          return (
            text.includes("Dataset Statistics:") &&
            text.includes("Episode Lengths") &&
            !text.includes("Computing episode statistics")
          );
        },
        async () =>
          page.evaluate(() => ({
            hasStatistics: document.body.innerText.includes("Dataset Statistics:"),
            hasEpisodeLengths: document.body.innerText.includes(
              "Episode Lengths",
            ),
          })),
      ),
    );
    console.log(
      `[staging] Statistics ${report.tabs.at(-1).elapsedMs} ms`,
    );
    report.artifacts.push(await snapshot(page, "02-statistics"));

    report.tabs.push(
      await clickTabAndWait(
        page,
        "Filtering",
        "filtering loaded",
        () => {
          const text = document.body.innerText;
          return (
            text.includes("Identify and flag problematic episodes") &&
            text.includes("Episode 评分筛选") &&
            !text.includes("Loading cross-episode data")
          );
        },
        async () =>
          page.evaluate(() => ({
            hasLengthFilter: document.body.innerText.includes(
              "Episode Length Filter",
            ),
            hasScoreFilter: document.body.innerText.includes(
              "Episode 评分筛选",
            ),
          })),
      ),
    );
    console.log(`[staging] Filtering ${report.tabs.at(-1).elapsedMs} ms`);
    report.artifacts.push(await snapshot(page, "03-filtering"));

    report.tabs.push(
      await clickTabAndWait(
        page,
        "Frames",
        "frames loaded",
        () => {
          const text = document.body.innerText;
          return (
            text.includes("Use first/last frame views") &&
            !text.includes("Loading episode frames")
          );
        },
        null,
      ),
    );
    try {
      await waitFor(
        page,
        "frame thumbnails",
        () => {
          const videos = [...document.querySelectorAll("video")];
          return (
            videos.length > 0 &&
            videos.every(
              (video) =>
                video.readyState >= 2 &&
                video.error === null &&
                video.seeking === false &&
                video.currentTime > 0,
            )
          );
        },
        null,
        { timeout: 15000 },
      );
    } catch (error) {
      const diagnostics = await page.evaluate(() => {
        const videos = [...document.querySelectorAll("video")];
        return {
          count: videos.length,
          states: videos.map((video) => ({
            src: video.currentSrc || video.src,
            readyState: video.readyState,
            networkState: video.networkState,
            currentTime: video.currentTime,
            duration: Number.isFinite(video.duration) ? video.duration : null,
            error: video.error
              ? { code: video.error.code, message: video.error.message }
              : null,
            paused: video.paused,
            width: video.videoWidth,
            height: video.videoHeight,
          })),
        };
      });
      throw new Error(
        `frame thumbnails timed out: ${JSON.stringify(diagnostics)}`,
      );
    }
    await page.waitForTimeout(350);
    const framesEvidence = await page.evaluate(() => {
      const videos = [...document.querySelectorAll("video")];
      const video = videos[0];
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
      return {
        frameThumbnails: videos.length,
        decodedThumbnails: videos.filter(
          (candidate) =>
            candidate.readyState >= 2 && candidate.error === null,
        ).length,
        seekedThumbnails: videos.filter(
          (candidate) => candidate.currentTime > 0,
        ).length,
        firstThumbnailMeanLuminance:
          Math.round((sum / (32 * 32 * 3)) * 100) / 100,
        hasCameraSelector: document.querySelectorAll("select").length > 0,
      };
    });
    Object.assign(report.tabs.at(-1), framesEvidence);
    report.tabs.at(-1).elapsedMs = elapsedSince(framesStarted);
    assert.ok(
      report.tabs.at(-1).decodedThumbnails > 0,
      "frame thumbnails decode",
    );
    assert.ok(
      report.tabs.at(-1).firstThumbnailMeanLuminance > 2,
      "frame thumbnails render non-blank pixels",
    );
    console.log(`[staging] Frames ${report.tabs.at(-1).elapsedMs} ms`);
    report.artifacts.push(await snapshot(page, "04-frames"));

    report.tabs.push(
      await clickTabAndWait(
        page,
        "Action Insights",
        "action insights loaded",
        () => {
          const text = document.body.innerText;
          return (
            text.includes("Action Autocorrelation") &&
            /Cross-Episode Action Variance[\s\S]{0,120}\(\d+ episodes sampled\)/.test(
              text,
            ) &&
            !text.includes("Loading cross-episode data")
          );
        },
        async () => {
          const text = await page.evaluate(() => document.body.innerText);
          const match = text.match(
            /\((\d+) episodes sampled\)/,
          );
          return {
            hasAutocorrelation: text.includes("Action Autocorrelation"),
            varianceEpisodesSampled: match ? Number(match[1]) : null,
          };
        },
      ),
    );
    console.log(
      `[staging] Action Insights ${report.tabs.at(-1).elapsedMs} ms`,
    );
    report.artifacts.push(await snapshot(page, "05-action-insights"));

    report.tabs.push(
      await clickTabAndWait(
        page,
        "Annotations",
        "annotations workspace loaded",
        () =>
          Boolean(document.querySelector('[aria-label="数据标注工作区"]')),
        async () =>
          page.evaluate(() => ({
            workspace: Boolean(
              document.querySelector('[aria-label="数据标注工作区"]'),
            ),
          })),
      ),
    );
    console.log(
      `[staging] Annotations ${report.tabs.at(-1).elapsedMs} ms`,
    );
    report.artifacts.push(await snapshot(page, "06-annotations"));

    report.tabs.push(
      await clickTabAndWait(
        page,
        "语言指令",
        "instruction studio loaded",
        () => {
          const text = document.body.innerText;
          return (
            text.includes("Language Template Studio") &&
            !text.includes("正在加载语言模板")
          );
        },
        async () =>
          page.evaluate(() => ({
            hasTemplateStudio: document.body.innerText.includes(
              "Language Template Studio",
            ),
          })),
      ),
    );
    console.log(
      `[staging] 语言指令 ${report.tabs.at(-1).elapsedMs} ms`,
    );
    report.artifacts.push(await snapshot(page, "07-instructions"));

    const doctorStarted = performance.now();
    await page.getByRole("tab", { name: "Doctor", exact: true }).click();
    const doctorFrame = page.locator('iframe[title="lerobot-doctor"]');
    await doctorFrame.waitFor({ state: "visible", timeout: TIMEOUT });
    const doctorSrc = await doctorFrame.getAttribute("src");
    assert.equal(
      doctorSrc,
      `/_data/doctor/?dataset=${encodeURIComponent(DATASET)}`,
      "Doctor iframe stays on the built-in same-origin route",
    );
    await waitFor(
      page,
      "Doctor content",
      () => {
        const frame = document.querySelector('iframe[title="lerobot-doctor"]');
        try {
          return frame?.contentDocument?.body?.innerText.includes(
            "LeRobot Doctor",
          );
        } catch {
          return false;
        }
      },
      null,
    );
    report.doctor = {
      elapsedMs: elapsedSince(doctorStarted),
      src: doctorSrc,
      showsTitle: true,
    };
    console.log(`[staging] Doctor ${report.doctor.elapsedMs} ms`);
    report.artifacts.push(await snapshot(page, "08-doctor"));

    const restoreStarted = performance.now();
    await page.getByRole("tab", { name: "Episodes", exact: true }).click();
    await waitForEpisode(page, 0);
    report.episodesAfterTabs = {
      elapsedMs: elapsedSince(restoreStarted),
      ...(await collectEpisodeEvidence(page)),
    };
    assert.equal(report.episodesAfterTabs.videos.length, 2);
    assert.ok(
      report.episodesAfterTabs.videos.every(
        (video) => video.readyState >= 2 && video.error === null,
      ),
    );
    assert.ok(report.episodesAfterTabs.signalCharts >= 9);
    console.log(
      `[staging] Episodes restored ${report.episodesAfterTabs.elapsedMs} ms`,
    );

    const batchStarted = performance.now();
    await page.goto(`${BASE}/${DATASET}/batch`, {
      waitUntil: "domcontentloaded",
      timeout: 60000,
    });
    await waitFor(
      page,
      "batch cards",
      () =>
        document.querySelectorAll(".batch-card").length > 0 &&
        !document.body.innerText.includes("正在读取视频目录"),
      null,
    );
    await waitFor(
      page,
      "batch videos ready",
      () => {
        const videos = [...document.querySelectorAll(".batch-card video")];
        return videos.length > 0 && videos.every((video) => video.readyState >= 2);
      },
      null,
    );
    const batchBeforePlay = await page.evaluate(() => ({
      sidebarEpisodes: document.querySelectorAll(
        ".bp-batch-sidebar nav > button",
      ).length,
      visibleCards: document.querySelectorAll(".batch-card").length,
      videos: document.querySelectorAll(".batch-card video").length,
      cameraOptions: document.querySelectorAll(
        'select[aria-label="统一视频视角"] option',
      ).length,
      hasPlay: [...document.querySelectorAll("button")].some((button) =>
        button.textContent?.includes("全部播放"),
      ),
      summary: document.querySelector(".batch-summary")?.textContent?.replace(
        /\s+/g,
        " ",
      ).trim(),
    }));
    assert.equal(
      batchBeforePlay.sidebarEpisodes,
      EPISODE_COUNT,
      "batch sidebar lists every episode",
    );
    assert.ok(batchBeforePlay.visibleCards > 0, "batch cards render");
    assert.equal(
      batchBeforePlay.visibleCards,
      batchBeforePlay.videos,
      "one video per batch card",
    );
    assert.ok(batchBeforePlay.cameraOptions >= 2, "camera selector is populated");
    assert.equal(batchBeforePlay.hasPlay, true, "batch play control exists");
    report.artifacts.push(await snapshot(page, "09-batch"));

    await page.getByRole("button", { name: "▶ 全部播放" }).click();
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll(".batch-card video")].some(
          (video) => !video.paused,
        ),
      null,
      { timeout: 10000 },
    );
    await page.getByRole("button", { name: "Ⅱ 全部暂停" }).click();
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll(".batch-card video")].every(
          (video) => video.paused,
        ),
      null,
      { timeout: 10000 },
    );
    report.batch = {
      elapsedMs: elapsedSince(batchStarted),
      ...batchBeforePlay,
      playPauseVerified: true,
    };
    console.log(`[staging] Batch ${report.batch.elapsedMs} ms`);

    assert.equal(
      telemetry.nonReadOnlyRequests.length,
      0,
      `read-only session issued mutations: ${telemetry.nonReadOnlyRequests.join(", ")}`,
    );
    assert.equal(
      telemetry.crossOriginRequests.length,
      0,
      `unexpected cross-origin requests: ${telemetry.crossOriginRequests.join(", ")}`,
    );
    assert.deepEqual(
      telemetry.httpErrors,
      [],
      `HTTP errors: ${telemetry.httpErrors.join(", ")}`,
    );
    assert.deepEqual(
      telemetry.failedRequests,
      [],
      `failed requests: ${telemetry.failedRequests.join(", ")}`,
    );
    assert.deepEqual(
      telemetry.pageErrors,
      [],
      `page errors: ${telemetry.pageErrors.join(", ")}`,
    );
    assert.deepEqual(
      telemetry.consoleErrors,
      [],
      `console errors: ${telemetry.consoleErrors.join(", ")}`,
    );

    report.readOnly = {
      methods: [...READ_ONLY_METHODS],
      nonReadOnlyRequests: telemetry.nonReadOnlyRequests.length,
      crossOriginRequests: telemetry.crossOriginRequests.length,
      httpErrors: telemetry.httpErrors.length,
      failedRequests: telemetry.failedRequests.length,
      pageErrors: telemetry.pageErrors.length,
      consoleErrors: telemetry.consoleErrors.length,
    };
    report.finishedAt = new Date().toISOString();
    console.log(JSON.stringify(report, null, 2));
  } catch (error) {
    try {
      report.failureArtifact = await snapshot(page, "failure");
    } catch {
      // Keep the original assertion failure.
    }
    report.telemetry = telemetry;
    console.error(JSON.stringify(report, null, 2));
    throw error;
  } finally {
    await context.close();
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
