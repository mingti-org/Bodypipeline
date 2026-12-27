import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const root = path.dirname(fileURLToPath(import.meta.url));
const datasetUrl = process.env.VIEWER_DATASET_URL || "/_data";
const doctorUrl = process.env.VIEWER_DOCTOR_URL || "/_data/doctor";

const defined = {
  "process.env.NODE_ENV": JSON.stringify("production"),
  "process.env.DATASET_URL": JSON.stringify(datasetUrl),
  "process.env.NEXT_PUBLIC_LEROBOT_DOCTOR_URL": JSON.stringify(doctorUrl),
  "process.env.NEXT_PUBLIC_ANNOTATE_BACKEND_URL": "undefined",
  "process.env.NEXT_PUBLIC_URDF_BASE_URL": JSON.stringify(""),
  "process.env.EPISODES": "undefined",
  "process.env.REPO_ID": "undefined",
  "process.env.MAX_DATASET_INFO_CACHE_ENTRIES": "undefined",
  "process.env.MAX_EPISODE_POINTS": "undefined",
  "process.env.MAX_FRAMES_OVERVIEW_EPISODES": "undefined",
  "process.env.MAX_CROSS_EPISODE_SAMPLE": "undefined",
  "process.env.MAX_CROSS_EPISODE_FRAMES_PER_EPISODE": "undefined",
};

const viewerLabels = {
  name: "bodypipeline-viewer-labels",
  enforce: "pre",
  transform(code, id) {
    if (!id.endsWith("episode-viewer.tsx")) return null;
    const next = code
      .replace(
        /\{renderTab\("episodes", "Episodes?"\)\}/g,
        '{renderTab("episodes", "EPISODE")}',
      )
      .replace(/(renderTab\(\s*"annotations",\s*)"Annotations"/g, '$1"标注"')
      .replace(/(renderTab\(\s*"statistics",\s*)"Statistics"/g, '$1"统计"')
      .replace(/(renderTab\(\s*"filtering",\s*)"Filtering"/g, '$1"筛选"')
      .replace(/(renderTab\(\s*"frames",\s*)"Frames"/g, '$1"帧预览"')
      .replace(/(renderTab\(\s*"insights",\s*)"Action Insights"/g, '$1"动作分析"')
      .replace(/(renderTab\(\s*"doctor",\s*)"Doctor"/g, '$1"DOCTOR"')
      .replace(/(renderTab\("urdf",\s*)"3D Replay"/g, '$1"3D 回放"');
    return next === code ? null : { code: next, map: null };
  },
};

export default defineConfig({
  root,
  base: "/_viewer/",
  plugins: [viewerLabels, react()],
  resolve: {
    alias: {
      "@": path.resolve(root, "src"),
      "next/navigation": path.resolve(root, "shims/next-navigation.ts"),
      "next/link": path.resolve(root, "shims/next-link.tsx"),
      "next/font/google": path.resolve(root, "shims/next-font-google.ts"),
    },
  },
  define: {
    ...defined,
    "process.env": "{}",
  },
  css: {
    postcss: path.resolve(root, "postcss.config.mjs"),
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    sourcemap: false,
    target: "es2022",
    chunkSizeWarningLimit: 2000,
  },
});
