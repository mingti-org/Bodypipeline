"use client";
// bodypipeline: episode-scoped camera sync v2

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useTime } from "../context/time-context";
import { FaExpand, FaCompress, FaTimes, FaEye, FaRedo } from "react-icons/fa";
import type { VideoInfo } from "@/types";
import { proxyHfUrl } from "@/utils/auth";
import { VideoOverlayCanvas } from "./video-overlay-canvas";
import { ColormappedVideo } from "./colormapped-video";
import {
  episodeClock,
  episodeTimeForMediaTime,
  followerNeedsCorrection,
  isAtEpisodeEnd,
  mediaTimeForEpisodeTime,
  type CameraTiming,
} from "@/utils/episode-data-model";

const SYNC_TOLERANCE_SECONDS = 0.12;
const SEEK_EPSILON_SECONDS = 0.002;
const STALL_TIMEOUT_MS = 10_000;

type CameraState = {
  status: "loading" | "ready" | "stalled" | "error";
  message?: string;
};

type VideoPlayerProps = {
  videosInfo: VideoInfo[];
  onVideosReady?: () => void;
  fps?: number;
  duration?: number;
  lastFrameTime?: number;
  episodeId?: number;
};

const videoEventCleanup = new WeakMap<HTMLVideoElement, () => void>();

function cameraTiming(
  info: VideoInfo | undefined,
  video: HTMLVideoElement | null,
): CameraTiming {
  const start = info?.isSegmented ? (info.segmentStart ?? 0) : 0;
  const rawEnd = info?.isSegmented ? info.segmentEnd : undefined;
  const end =
    typeof rawEnd === "number" && Number.isFinite(rawEnd)
      ? rawEnd
      : Number.isFinite(video?.duration)
        ? (video as HTMLVideoElement).duration
        : start;
  return { start, end };
}

function withRetry(url: string, retry: number): string {
  if (!retry) return url;
  const separator = url.includes("?") ? "&" : "?";
  return `${url}${separator}retry=${retry}`;
}

export const SimpleVideosPlayer = ({
  videosInfo: sourceVideosInfo,
  onVideosReady,
  fps = 30,
  duration = 0,
  lastFrameTime,
  episodeId,
}: VideoPlayerProps) => {
  const videosInfo = useMemo(() => {
    const cameraOrder = [
      "observation.images.left_wrist",
      "observation.images.head",
      "observation.images.right_wrist",
    ];
    const rank = (filename: string) => {
      const index = cameraOrder.indexOf(filename);
      return index < 0 ? cameraOrder.length : index;
    };
    return [...sourceVideosInfo].sort((a, b) => rank(a.filename) - rank(b.filename));
  }, [sourceVideosInfo]);

  const { currentTime, seek, externalSeekVersion, isPlaying, setIsPlaying } =
    useTime();
  const safeFps = Number.isFinite(fps) && fps > 0 ? fps : 30;
  const safeDuration =
    Number.isFinite(duration) && duration > 0 ? duration : 0;
  const clock = useMemo(() => {
    const frameCount =
      typeof lastFrameTime === "number" && Number.isFinite(lastFrameTime)
        ? Math.max(1, Math.round(lastFrameTime * safeFps) + 1)
        : Math.max(1, Math.round(safeDuration * safeFps));
    return episodeClock({
      length: frameCount,
      fps: safeFps,
      videoFrom: 0,
      videoTo:
        typeof lastFrameTime === "number" && Number.isFinite(lastFrameTime)
          ? lastFrameTime + 1 / safeFps
          : safeDuration,
    });
  }, [lastFrameTime, safeDuration, safeFps]);
  const clockRef = useRef(clock);
  clockRef.current = clock;

  const videoRefs = useRef<(HTMLVideoElement | null)[]>([]);
  const [videoEls, setVideoEls] = useState<(HTMLVideoElement | null)[]>(() => []);
  const videoRefCallbacksRef = useRef<((el: HTMLVideoElement | null) => void)[]>([]);
  while (videoRefCallbacksRef.current.length < videosInfo.length) {
    const idx = videoRefCallbacksRef.current.length;
    videoRefCallbacksRef.current.push((el: HTMLVideoElement | null) => {
      videoRefs.current[idx] = el;
      setVideoEls((prev) => {
        if (prev[idx] === el) return prev;
        const next = prev.slice();
        next[idx] = el;
        return next;
      });
    });
  }

  const [hiddenVideos, setHiddenVideos] = useState<string[]>([]);
  const [enlargedVideo, setEnlargedVideo] = useState<string | null>(null);
  const [showHiddenMenu, setShowHiddenMenu] = useState(false);
  const [cameraStates, setCameraStates] = useState<Record<string, CameraState>>({});
  const [retryTokens, setRetryTokens] = useState<Record<string, number>>({});

  const hiddenSet = useMemo(() => new Set(hiddenVideos), [hiddenVideos]);
  const firstVisibleIdx = videosInfo.findIndex(
    (video) => !hiddenSet.has(video.filename),
  );
  const targetTimeRef = useRef(currentTime);
  targetTimeRef.current = currentTime;
  const playbackActiveRef = useRef(isPlaying);
  playbackActiveRef.current = isPlaying;
  const hiddenSetRef = useRef(hiddenSet);
  hiddenSetRef.current = hiddenSet;
  const cameraStatesRef = useRef(cameraStates);
  cameraStatesRef.current = cameraStates;
  const firstVisibleIdxRef = useRef(firstVisibleIdx);
  firstVisibleIdxRef.current = firstVisibleIdx;
  const lastSeekVersionRef = useRef(-1);
  const initializedRef = useRef<Set<string>>(new Set());
  const readyNotifiedRef = useRef(false);
  const loadedSourcesRef = useRef<Record<number, string>>({});
  const loadedRetriesRef = useRef<Record<number, number>>({});
  const frameCallbacksRef = useRef<Record<number, number>>({});
  const onVideosReadyRef = useRef(onVideosReady);
  onVideosReadyRef.current = onVideosReady;

  const setCameraState = useCallback(
    (filename: string, state: CameraState) => {
      setCameraStates((prev) => {
        const current = prev[filename];
        if (
          current?.status === state.status &&
          current?.message === state.message
        ) {
          return prev;
        }
        return { ...prev, [filename]: state };
      });
    },
    [],
  );

  const driverIndexRef = useRef(0);
  const visibleReadyIndex = useCallback(() => {
    const hidden = hiddenSetRef.current;
    const states = cameraStatesRef.current;
    const fallback = videosInfo.findIndex((v) => !hidden.has(v.filename));
    const ready = videosInfo.findIndex(
      (v) =>
        !hidden.has(v.filename) &&
        states[v.filename]?.status !== "error" &&
        states[v.filename]?.status !== "stalled",
    );
    if (ready >= 0) return ready;
    return fallback >= 0 ? fallback : 0;
  }, [videosInfo]);

  const notifyReady = useCallback(() => {
    if (readyNotifiedRef.current) return;
    readyNotifiedRef.current = true;
    onVideosReadyRef.current?.();
  }, []);

  useEffect(() => {
    if (!enlargedVideo) return;
    const close = (event: KeyboardEvent) => {
      if (event.key === "Escape") setEnlargedVideo(null);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [enlargedVideo]);

  useEffect(() => {
    readyNotifiedRef.current = false;
    initializedRef.current.clear();
    setCameraStates({});
    setRetryTokens({});
    const nextHidden = hiddenVideos.filter((filename) =>
      videosInfo.some((info) => info.filename === filename),
    );
    if (nextHidden.length !== hiddenVideos.length) setHiddenVideos(nextHidden);
    if (!videosInfo.length) notifyReady();
    // episodeId is the explicit reset key; hidden preferences survive.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [episodeId, videosInfo.map((v) => `${v.filename}:${v.url}`).join("|")]);

  useEffect(() => {
    let cancelled = false;
    const timers: ReturnType<typeof setTimeout>[] = [];
    videoRefs.current.forEach((video, index) => {
      if (!video) return;
      const info = videosInfo[index];
      if (!info) return;
      const previousCleanup = videoEventCleanup.get(video);
      if (previousCleanup) {
        previousCleanup();
        videoEventCleanup.delete(video);
      }

      const previousSource = loadedSourcesRef.current[index];
      const previousRetry = loadedRetriesRef.current[index] ?? 0;
      const sourceKey = `${info.filename}:${info.url}`;
      const retryToken = retryTokens[info.filename] ?? 0;
      if (previousSource !== sourceKey) {
        loadedSourcesRef.current[index] = sourceKey;
        initializedRef.current.delete(info.filename);
        if (previousSource !== undefined) {
          setCameraState(info.filename, { status: "loading" });
          video.load();
        }
      } else if (previousRetry !== retryToken) {
        initializedRef.current.delete(info.filename);
        setCameraState(info.filename, { status: "loading" });
        video.load();
      }
      loadedRetriesRef.current[index] = retryToken;

      const applyTarget = (force = false) => {
        const timing = cameraTiming(info, video);
        const clockNow = clockRef.current;
        const target = mediaTimeForEpisodeTime(
          timing,
          targetTimeRef.current,
          clockNow,
        );
        if (force || !initializedRef.current.has(info.filename)) {
          initializedRef.current.add(info.filename);
          if (
            video.readyState >= HTMLMediaElement.HAVE_METADATA &&
            Math.abs(video.currentTime - target) > SEEK_EPSILON_SECONDS
          ) {
            video.currentTime = target;
          }
        }
      };

      const markReady = () => {
        if (cancelled) return;
        const state = cameraStatesRef.current[info.filename];
        if (state?.status === "error") return;
        setCameraState(info.filename, { status: "ready" });
        applyTarget();
        if (index === driverIndexRef.current || !readyNotifiedRef.current) {
          notifyReady();
        }
      };

      const handleError = () => {
        if (cancelled) return;
        const code = video.error?.code;
        const message =
          code === MediaError.MEDIA_ERR_NETWORK
            ? "网络读取失败"
            : code === MediaError.MEDIA_ERR_DECODE
              ? "视频解码失败"
              : code === MediaError.MEDIA_ERR_SRC_NOT_SUPPORTED
                ? "地址不存在或格式不支持"
                : "浏览器无法加载该视频";
        setCameraState(info.filename, { status: "error", message });
      };

      const handleLoaded = () => markReady();

      const handleSourceError = () => {
        if (cancelled) return;
        if (video.error) {
          handleError();
          return;
        }
        setCameraState(info.filename, {
          status: "error",
          message: "地址不存在或格式不支持",
        });
      };

      const loopAllVideos = () => {
        videoRefs.current.forEach((other, otherIdx) => {
          if (!other) return;
          const otherInfo = videosInfo[otherIdx];
          if (!otherInfo) return;
          if (hiddenSetRef.current.has(otherInfo.filename)) return;
          const timing = cameraTiming(otherInfo, other);
          if (
            other.readyState >= HTMLMediaElement.HAVE_METADATA &&
            other.currentTime !== timing.start
          ) {
            other.currentTime = timing.start;
          }
        });
        seek(0, "video");
      };

      const reportPrimaryTime = (mediaTime: number) => {
        if (!playbackActiveRef.current || video.seeking) return;
        const driver = driverIndexRef.current;
        if (index !== driver) return;
        const timing = cameraTiming(info, video);
        const clockNow = clockRef.current;
        if (isAtEpisodeEnd(timing, mediaTime, clockNow)) {
          loopAllVideos();
          return;
        }
        const episodeTime = episodeTimeForMediaTime(
          timing,
          mediaTime,
          clockNow,
        );
        seek(episodeTime, "video");
        videosInfo.forEach((otherInfo, otherIdx) => {
          if (otherIdx === index) return;
          if (hiddenSetRef.current.has(otherInfo.filename)) return;
          const other = videoRefs.current[otherIdx];
          if (
            !other ||
            other.seeking ||
            other.readyState < HTMLMediaElement.HAVE_METADATA ||
            cameraStatesRef.current[otherInfo.filename]?.status === "error"
          ) {
            return;
          }
          const otherTiming = cameraTiming(otherInfo, other);
          const followerTime = episodeTimeForMediaTime(
            otherTiming,
            other.currentTime,
            clockNow,
          );
          if (
            followerNeedsCorrection(
              episodeTime,
              followerTime,
              SYNC_TOLERANCE_SECONDS,
            )
          ) {
            other.currentTime = Math.max(
              otherTiming.start,
              mediaTimeForEpisodeTime(otherTiming, episodeTime, clockNow),
            );
            if (playbackActiveRef.current && other.paused) {
              other.play().catch(() => {});
            }
          }
        });
      };

      const hasFrameCallback =
        typeof video.requestVideoFrameCallback === "function";
      const handleTimeUpdate = () => {
        if (!playbackActiveRef.current || video.seeking) return;
        if (index === driverIndexRef.current && !hasFrameCallback) {
          reportPrimaryTime(video.currentTime);
        }
      };

      const handlePlaying = () => {
        if (!cancelled) {
          setCameraState(info.filename, { status: "ready" });
        }
      };
      const handleWaiting = () => {
        if (cancelled || !playbackActiveRef.current) return;
        // Keep a previously ready camera visible while it rebuffers; only a
        // never-ready camera shows loading.
        if (cameraStatesRef.current[info.filename]?.status !== "ready") {
          setCameraState(info.filename, { status: "loading" });
        }
      };

      video.addEventListener("loadeddata", handleLoaded);
      video.addEventListener("canplay", handleLoaded);
      video.addEventListener("error", handleError);
      video.addEventListener("timeupdate", handleTimeUpdate);
      video.addEventListener("playing", handlePlaying);
      video.addEventListener("waiting", handleWaiting);
      const source = video.querySelector("source");
      source?.addEventListener("error", handleSourceError);

      let frameCallback: number | null = null;
      if (hasFrameCallback) {
        const onFrame = (_now: number, metadata: VideoFrameCallbackMetadata) => {
          if (cancelled) return;
          if (index === driverIndexRef.current && playbackActiveRef.current) {
            reportPrimaryTime(metadata.mediaTime);
          }
          frameCallback = video.requestVideoFrameCallback(onFrame);
          frameCallbacksRef.current[index] = frameCallback;
        };
        frameCallback = video.requestVideoFrameCallback(onFrame);
        frameCallbacksRef.current[index] = frameCallback;
      }

      const state = cameraStatesRef.current[info.filename];
      if (video.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA) {
        queueMicrotask(markReady);
      } else if (video.error) {
        queueMicrotask(handleError);
      } else {
        setCameraState(info.filename, { status: "loading" });
        const timer = setTimeout(() => {
          if (
            cancelled ||
            cameraStatesRef.current[info.filename]?.status === "ready" ||
            cameraStatesRef.current[info.filename]?.status === "error"
          ) {
            return;
          }
          setCameraState(info.filename, {
            status: "stalled",
            message: "加载超时，视频尚未就绪",
          });
        }, STALL_TIMEOUT_MS);
        timers.push(timer);
      }
      if (state?.status === "error") handleError();

      videoEventCleanup.set(video, () => {
        video.removeEventListener("loadeddata", handleLoaded);
        video.removeEventListener("canplay", handleLoaded);
        video.removeEventListener("error", handleError);
        video.removeEventListener("timeupdate", handleTimeUpdate);
        video.removeEventListener("playing", handlePlaying);
        video.removeEventListener("waiting", handleWaiting);
        source?.removeEventListener("error", handleSourceError);
        if (frameCallback !== null) {
          video.cancelVideoFrameCallback(frameCallback);
        }
      });
    });
    return () => {
      cancelled = true;
      timers.forEach(clearTimeout);
      videoRefs.current.forEach((video) => {
        if (!video) return;
        const cleanup = videoEventCleanup.get(video);
        if (cleanup) {
          cleanup();
          videoEventCleanup.delete(video);
        }
      });
    };
    // retryTokens trigger a fresh source load for the affected camera.
  }, [
    videosInfo,
    episodeId,
    notifyReady,
    setCameraState,
    seek,
    JSON.stringify(retryTokens),
  ]);

  useEffect(() => {
    driverIndexRef.current = visibleReadyIndex();
  }, [visibleReadyIndex, cameraStates, videosInfo, hiddenSet]);

  // External seek drives every visible camera through the same conversion.
  useEffect(() => {
    if (externalSeekVersion === lastSeekVersionRef.current) return;
    lastSeekVersionRef.current = externalSeekVersion;
    const clockNow = clockRef.current;
    videoRefs.current.forEach((video, index) => {
      if (!video) return;
      const info = videosInfo[index];
      if (!info || hiddenSet.has(info.filename)) return;
      if (cameraStates[info.filename]?.status === "error") return;
      const timing = cameraTiming(info, video);
      const target = mediaTimeForEpisodeTime(timing, currentTime, clockNow);
      if (
        video.readyState >= HTMLMediaElement.HAVE_METADATA &&
        Math.abs(video.currentTime - target) > SEEK_EPSILON_SECONDS
      ) {
        video.currentTime = target;
      }
    });
  }, [externalSeekVersion, currentTime, videosInfo, hiddenSet, cameraStates]);

  // Align before resuming playback, including cameras just made visible.
  useEffect(() => {
    const clockNow = clockRef.current;
    videoRefs.current.forEach((video, index) => {
      if (!video) return;
      const info = videosInfo[index];
      if (!info || hiddenSet.has(info.filename)) return;
      if (cameraStates[info.filename]?.status === "error") return;
      if (cameraStates[info.filename]?.status === "stalled") return;
      if (video.readyState < HTMLMediaElement.HAVE_METADATA) return;
      const timing = cameraTiming(info, video);
      const target = mediaTimeForEpisodeTime(timing, currentTime, clockNow);
      if (isPlaying) {
        if (Math.abs(video.currentTime - target) > SYNC_TOLERANCE_SECONDS) {
          video.currentTime = target;
        }
        const playResult = video.play();
        if (playResult && typeof playResult.catch === "function") {
          playResult.catch((error: DOMException) => {
            if (error?.name === "AbortError") return;
            setCameraState(info.filename, {
              status: "error",
              message:
                error?.name === "NotAllowedError"
                  ? "浏览器阻止了自动播放，请点击播放"
                  : error?.message || "播放失败",
            });
          });
        }
      } else {
        video.pause();
      }
    });
  }, [isPlaying, hiddenSet, videosInfo, cameraStates, currentTime, setCameraState]);

  const retryCamera = (filename: string) => {
    setCameraState(filename, { status: "loading" });
    initializedRef.current.delete(filename);
    setRetryTokens((prev) => ({ ...prev, [filename]: (prev[filename] ?? 0) + 1 }));
  };

  return (
    <>
      {hiddenVideos.length > 0 && (
        <div className="relative mb-4">
          <button
            className="inline-flex items-center gap-2 h-8 rounded-md panel px-3 text-xs text-slate-300 hover:text-slate-100 hover:bg-white/5 transition-colors"
            onClick={() => setShowHiddenMenu(!showHiddenMenu)}
          >
            <FaEye size={11} /> Show hidden · {hiddenVideos.length}
          </button>
          {showHiddenMenu && (
            <div className="absolute left-0 mt-1.5 w-max panel-raised bg-[var(--surface-1)] shadow-xl p-1.5 z-50">
              <div className="mb-1 px-2 text-[10px] uppercase tracking-wide text-slate-500">
                Restore hidden videos
              </div>
              {hiddenVideos.map((filename) => (
                <button
                  key={filename}
                  className="block w-full text-left px-2 py-1 rounded-md text-xs text-slate-300 hover:text-slate-100 hover:bg-white/5 transition-colors"
                  onClick={() =>
                    setHiddenVideos((prev) =>
                      prev.filter((v) => v !== filename),
                    )
                  }
                >
                  {filename}
                </button>
              ))}
            </div>
          )}
        </div>
      )}

      <div className="camera-stage" data-visible={videosInfo.length - hiddenVideos.length}>
        {videosInfo.map((info, idx) => {
          if (hiddenVideos.includes(info.filename)) return null;
          const isEnlarged = enlargedVideo === info.filename;
          const status = cameraStates[info.filename] ?? { status: "loading" };
          const retryToken = retryTokens[info.filename] ?? 0;
          const isDriver = idx === driverIndexRef.current;

          return (
            <div
              key={info.filename}
              className={`camera-view${isEnlarged ? " camera-view-enlarged" : ""}`}
            >
              <p className="camera-view-heading">
                <span title={info.filename}>
                  {({
                    "observation.images.head": "主视角 · HEAD",
                    "observation.images.left_wrist": "左腕视角 · LEFT WRIST",
                    "observation.images.right_wrist": "右腕视角 · RIGHT WRIST",
                  } as Record<string, string>)[info.filename] ??
                    info.filename.replace("observation.images.", "")}
                </span>
                <span className="flex gap-0.5 shrink-0">
                  <button
                    title={isEnlarged ? "Minimize" : "Enlarge"}
                    className="p-1 rounded text-slate-500 hover:text-slate-200 hover:bg-white/5 transition-colors"
                    onClick={() =>
                      setEnlargedVideo(isEnlarged ? null : info.filename)
                    }
                  >
                    {isEnlarged ? <FaCompress size={10} /> : <FaExpand size={10} />}
                  </button>
                  <button
                    title="Hide Video"
                    className="p-1 rounded text-slate-500 hover:text-slate-200 hover:bg-white/5 transition-colors disabled:opacity-30 disabled:hover:bg-transparent"
                    onClick={() => {
                      setHiddenVideos((prev) => [...prev, info.filename]);
                      if (enlargedVideo === info.filename) setEnlargedVideo(null);
                    }}
                    disabled={
                      videosInfo.filter(
                        (v) => !hiddenVideos.includes(v.filename),
                      ).length === 1
                    }
                  >
                    <FaTimes size={10} />
                  </button>
                </span>
              </p>
              <div className="camera-frame relative">
                <video
                  ref={videoRefCallbacksRef.current[idx]}
                  className={info.isGrayscale ? "opacity-0" : ""}
                  muted
                  playsInline
                  preload="auto"
                  crossOrigin="anonymous"
                >
                  <source
                    key={`${info.url}:${retryToken}`}
                    src={withRetry(proxyHfUrl(info.url), retryToken)}
                    type="video/mp4"
                  />
                  Your browser does not support the video tag.
                </video>
                <ColormappedVideo
                  videoEl={videoEls[idx] ?? null}
                  active={info.isGrayscale}
                  range={info.colormapRange}
                />
                <VideoOverlayCanvas
                  videoEl={videoEls[idx] ?? null}
                  cameraKey={info.filename}
                />
                {status.status === "loading" && (
                  <div className="camera-status" role="status">
                    <span className="camera-status-spinner" aria-hidden="true" />
                    正在加载视频…
                  </div>
                )}
                {(status.status === "error" || status.status === "stalled") && (
                  <div className="camera-status camera-status-error" role="alert">
                    <strong>
                      {status.status === "error"
                        ? isDriver && idx === firstVisibleIdx
                          ? "主视角加载失败"
                          : "视频加载失败"
                        : "视频加载超时（尚未就绪）"}
                    </strong>
                    {status.message && <span>{status.message}</span>}
                    {status.status === "error" && idx === firstVisibleIdx &&
                      videosInfo.some(
                        (v, i) =>
                          i !== idx &&
                          !hiddenVideos.includes(v.filename) &&
                          cameraStates[v.filename]?.status === "ready",
                      ) && <span>可切换到其他已就绪相机。</span>}
                    <button type="button" onClick={() => retryCamera(info.filename)}>
                      <FaRedo size={10} /> 重试
                    </button>
                  </div>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </>
  );
};

export default SimpleVideosPlayer;
