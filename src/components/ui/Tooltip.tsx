import React, { useCallback, useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { useFloatingPosition } from "./useFloatingPosition";

const HOVER_DELAY_MS = 400;

/**
 * Portal-mounted Tooltip with viewport collision flip/clamp, `role="tooltip"`
 * + `aria-describedby`, Escape close, and unmount timer cleanup.
 */
export default function Tooltip({
  content,
  children,
}: {
  content: React.ReactNode;
  children: React.ReactNode;
}) {
  const tipId = useId();
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLSpanElement>(null);
  const floatingRef = useRef<HTMLSpanElement>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);

  const clearTimer = useCallback(() => {
    if (timer.current) {
      clearTimeout(timer.current);
      timer.current = null;
    }
  }, []);

  const showSoon = useCallback(() => {
    clearTimer();
    timer.current = setTimeout(() => setOpen(true), HOVER_DELAY_MS);
  }, [clearTimer]);

  const hide = useCallback(() => {
    clearTimer();
    setOpen(false);
  }, [clearTimer]);

  useEffect(() => () => clearTimer(), [clearTimer]);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") hide();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [open, hide]);

  const { style } = useFloatingPosition({
    open,
    triggerRef,
    floatingRef,
    placement: "top",
    offset: 6,
  });

  return (
    <>
      <span
        ref={triggerRef}
        aria-describedby={open ? tipId : undefined}
        className="relative inline-flex max-w-full min-w-0"
        onMouseEnter={showSoon}
        onMouseLeave={hide}
        onFocusCapture={() => {
          clearTimer();
          setOpen(true);
        }}
        onBlurCapture={hide}
      >
        {children}
      </span>
      {open &&
        typeof document !== "undefined" &&
        createPortal(
          <span
            ref={floatingRef}
            id={tipId}
            role="tooltip"
            style={style}
            className="fixed z-ds-tooltip max-w-60 whitespace-normal break-words rounded-ds-sm border border-ds-line-strong bg-ds-panel-2 px-2.5 py-1.5 text-xs text-ds-text-1 shadow-ds-popover pointer-events-none"
          >
            {content}
          </span>,
          document.body,
        )}
    </>
  );
}
