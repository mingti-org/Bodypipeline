import React, { useEffect } from "react";
import { createRoot } from "react-dom/client";

import "./src/app/globals.css";
import "./src/app/viewer-ui.css";
import "./src/app/batch-preview.css";
import "./src/app/task-annotation.css";
import "./src/app/workbench.css";

import EpisodeViewer from "./src/app/[org]/[dataset]/[episode]/episode-viewer";
import BatchPreview from "./src/components/batch-preview";
import { navigate, useLocationHref } from "./shims/next-navigation";
import { installPreviewMonitor } from "@/utils/preview-session";

const THEME_KEY = "bodypipeline-theme";

function readCookieTheme(): string | null {
  const match = document.cookie
    .split("; ")
    .find((value) => value.startsWith("bodypipeline_theme="));
  return match ? decodeURIComponent(match.split("=")[1] ?? "") : null;
}

function applyTheme(theme: string | null | undefined) {
  const value = theme === "dark" ? "dark" : "light";
  document.documentElement.dataset.theme = value;
  document.documentElement.style.colorScheme = value;
}

function initTheme() {
  let saved: string | null = null;
  try {
    saved = readCookieTheme() || localStorage.getItem(THEME_KEY);
  } catch {
    saved = readCookieTheme();
  }
  applyTheme(saved);
  document.addEventListener("click", (event) => {
    if (
      !(event.target instanceof Element) ||
      !event.target.closest("[data-theme-toggle]")
    ) {
      return;
    }
    const theme =
      document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    applyTheme(theme);
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch {
      // Theme still works without storage.
    }
    document.cookie = `bodypipeline_theme=${theme}; Path=/; Max-Age=31536000; SameSite=Lax`;
  });
  // Cookies share the preference between the workbench and viewer pages.
  window.addEventListener("focus", () => {
    const theme = readCookieTheme();
    if (theme) applyTheme(theme);
  });
  window.addEventListener("storage", (event) => {
    if (event.key === THEME_KEY) applyTheme(event.newValue);
  });
}

initTheme();
installPreviewMonitor();

type Route =
  | { kind: "home" }
  | { kind: "dataset"; org: string; dataset: string }
  | { kind: "episode"; org: string; dataset: string; episode: number }
  | { kind: "batch"; org: string; dataset: string }
  | { kind: "unknown" };

function parseRoute(href: string): Route {
  const pathname = href.split(/[?#]/, 1)[0] || "/";
  let parts: string[];
  try {
    parts = pathname
      .split("/")
      .filter(Boolean)
      .map((part) => decodeURIComponent(part));
  } catch {
    return { kind: "unknown" };
  }
  if (parts.length === 0) return { kind: "home" };
  if (parts.length === 2) {
    return { kind: "dataset", org: parts[0], dataset: parts[1] };
  }
  if (parts.length === 3) {
    if (parts[2] === "batch") {
      return { kind: "batch", org: parts[0], dataset: parts[1] };
    }
    if (parts[2].startsWith("episode_")) {
      const episode = Number(parts[2].slice("episode_".length));
      if (Number.isInteger(episode) && episode >= 0) {
        return { kind: "episode", org: parts[0], dataset: parts[1], episode };
      }
    }
  }
  return { kind: "unknown" };
}

function App() {
  const href = useLocationHref();
  const route = parseRoute(href);

  useEffect(() => {
    if (route.kind === "dataset") {
      navigate(`/${encodeURIComponent(route.org)}/${encodeURIComponent(route.dataset)}/episode_0`, {
        replace: true,
      });
    }
  }, [route.kind, route.kind === "dataset" ? route.org : "", route.kind === "dataset" ? route.dataset : ""]);

  if (route.kind === "episode") {
    return (
      <EpisodeViewer
        key={`${route.org}/${route.dataset}`}
        org={route.org}
        dataset={route.dataset}
        episodeId={route.episode}
      />
    );
  }
  if (route.kind === "batch") {
    return <BatchPreview key={`${route.org}/${route.dataset}`} repoId={`${route.org}/${route.dataset}`} />;
  }
  if (route.kind === "dataset") return null;
  if (route.kind === "home") {
    return (
      <div className="flex h-screen items-center justify-center text-sm text-slate-400">
        请从 BodyPipeline 管理台打开数据预览。
      </div>
    );
  }
  return (
    <div className="flex h-screen items-center justify-center text-sm text-red-300">
      预览路径无效。
    </div>
  );
}

const container = document.getElementById("root");
if (!container) throw new Error("Visualizer root element is missing");
createRoot(container).render(<App />);
