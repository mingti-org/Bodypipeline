"use client";
import React, { useEffect, useRef, useState } from "react";

const KEY = "bodypipeline-preview-sidebar-width";
const DEFAULT = 280;
const maxWidth = () => Math.min(560, Math.max(220, window.innerWidth - 420));
export function useSidebarResize() {
  const [width, setWidth] = useState(DEFAULT);
  useEffect(() => {
    try {
      const value = Number(localStorage.getItem(KEY));
      if (Number.isFinite(value) && value >= 220)
        setWidth(Math.min(value, maxWidth()));
    } catch {
      /* optional preference */
    }
    const resize = () => setWidth((value) => Math.min(value, maxWidth()));
    window.addEventListener("resize", resize);
    return () => window.removeEventListener("resize", resize);
  }, []);
  const update = (value: number) => {
    const next = Math.round(Math.max(220, Math.min(maxWidth(), value)));
    setWidth(next);
    try {
      localStorage.setItem(KEY, String(next));
    } catch {
      /* resizing still works */
    }
  };
  return {
    width,
    update,
    style: { "--bp-sidebar-width": `${width}px` } as React.CSSProperties,
  };
}

export function SidebarResizeHandle({
  width,
  update,
}: {
  width: number;
  update: (width: number) => void;
}) {
  const start = useRef<{ x: number; width: number } | null>(null);
  const [dragging, setDragging] = useState(false);
  return (
    <div
      role="separator"
      aria-label="调整左侧栏宽度"
      aria-orientation="vertical"
      aria-valuemin={220}
      aria-valuemax={560}
      aria-valuenow={width}
      tabIndex={0}
      className={`bp-sidebar-resizer${dragging ? " dragging" : ""}`}
      title="左右拖动调整宽度；方向键微调，双击恢复默认"
      onDoubleClick={() => update(DEFAULT)}
      onKeyDown={(event) => {
        const value =
          event.key === "ArrowLeft"
            ? width - 24
            : event.key === "ArrowRight"
              ? width + 24
              : event.key === "Home"
                ? 220
                : event.key === "End"
                  ? maxWidth()
                  : null;
        if (value !== null) {
          event.preventDefault();
          event.stopPropagation();
          update(value);
        }
      }}
      onPointerDown={(event) => {
        if (event.button !== 0) return;
        event.preventDefault();
        event.currentTarget.setPointerCapture(event.pointerId);
        start.current = { x: event.clientX, width };
        setDragging(true);
      }}
      onPointerMove={(event) => {
        if (start.current)
          update(start.current.width + event.clientX - start.current.x);
      }}
      onPointerUp={() => {
        start.current = null;
        setDragging(false);
      }}
      onPointerCancel={() => {
        start.current = null;
        setDragging(false);
      }}
      onLostPointerCapture={() => {
        start.current = null;
        setDragging(false);
      }}
    >
      <span />
    </div>
  );
}
