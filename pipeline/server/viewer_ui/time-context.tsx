import React, {
  createContext,
  useContext,
  useRef,
  useState,
  useCallback,
  useEffect,
} from "react";

type TimeUpdateSource = "external" | "video";

type TimeContextType = {
  currentTime: number;
  seek: (t: number, source?: TimeUpdateSource) => void;
  externalSeekVersion: number;
  subscribe: (cb: (t: number) => void) => () => void;
  isPlaying: boolean;
  setIsPlaying: React.Dispatch<React.SetStateAction<boolean>>;
  duration: number;
  setDuration: React.Dispatch<React.SetStateAction<number>>;
  maxTime: number;
  setMaxTime: React.Dispatch<React.SetStateAction<number>>;
  episodeKey?: string;
};

const TimeContext = createContext<TimeContextType | undefined>(undefined);

export const useTime = () => {
  const ctx = useContext(TimeContext);
  if (!ctx) throw new Error("useTime must be used within a TimeProvider");
  return ctx;
};

const TIME_RENDER_THROTTLE_MS = 80;

function finiteNonNegative(value: number, fallback = 0): number {
  return Number.isFinite(value) && value >= 0 ? value : fallback;
}

export const TimeProvider: React.FC<{
  children: React.ReactNode;
  duration: number;
  maxTime?: number;
  episodeKey?: string;
}> = ({ children, duration: durationProp, maxTime: maxTimeProp, episodeKey }) => {
  const duration = finiteNonNegative(durationProp);
  const maxTime = finiteNonNegative(maxTimeProp ?? duration, duration);
  const limitRef = useRef(maxTime);
  limitRef.current = maxTime;

  const [currentTime, setCurrentTimeState] = useState(0);
  const [isPlaying, setIsPlaying] = useState(false);
  const [internalDuration, setInternalDuration] = useState(duration);
  const [internalMaxTime, setInternalMaxTime] = useState(maxTime);
  const [externalSeekVersion, setExternalSeekVersion] = useState(0);
  const listeners = useRef<Set<(t: number) => void>>(new Set());

  const timeRef = useRef(0);
  const rafId = useRef<number | null>(null);
  const lastRenderTime = useRef(0);

  useEffect(() => {
    setInternalDuration(duration);
    setInternalMaxTime(maxTime);
    const clamped = Math.max(0, Math.min(maxTime, timeRef.current));
    timeRef.current = clamped;
    setCurrentTimeState(clamped);
  }, [duration, maxTime, episodeKey]);

  const updateTime = useCallback(
    (value: number, source: TimeUpdateSource = "external") => {
      if (!Number.isFinite(value)) return;
      const clamped = Math.max(0, Math.min(limitRef.current, value));
      timeRef.current = clamped;
      listeners.current.forEach((fn) => fn(clamped));

      if (source === "external") {
        lastRenderTime.current = performance.now();
        setCurrentTimeState(clamped);
        setExternalSeekVersion((v) => v + 1);
        return;
      }

      if (rafId.current === null) {
        rafId.current = requestAnimationFrame(() => {
          rafId.current = null;
          const now = performance.now();
          if (now - lastRenderTime.current >= TIME_RENDER_THROTTLE_MS) {
            lastRenderTime.current = now;
            setCurrentTimeState(timeRef.current);
          }
        });
      }
    },
    [],
  );

  useEffect(() => {
    return () => {
      if (rafId.current !== null) cancelAnimationFrame(rafId.current);
    };
  }, []);

  useEffect(() => {
    if (!isPlaying) setCurrentTimeState(timeRef.current);
  }, [isPlaying]);

  useEffect(() => {
    if (!isPlaying && rafId.current !== null) {
      cancelAnimationFrame(rafId.current);
      rafId.current = null;
      setCurrentTimeState(timeRef.current);
    }
  }, [isPlaying]);

  const subscribe = useCallback((cb: (t: number) => void) => {
    listeners.current.add(cb);
    return () => listeners.current.delete(cb);
  }, []);

  return (
    <TimeContext.Provider
      value={{
        currentTime,
        seek: updateTime,
        externalSeekVersion,
        subscribe,
        isPlaying,
        setIsPlaying,
        duration: internalDuration,
        setDuration: setInternalDuration,
        maxTime: internalMaxTime,
        setMaxTime: setInternalMaxTime,
        episodeKey,
      }}
    >
      {children}
    </TimeContext.Provider>
  );
};
