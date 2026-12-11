import { useCallback, useLayoutEffect, useState, type CSSProperties, type RefObject } from "react";

export type FloatingPlacement = "bottom-start" | "top";

export type FloatingPositionOptions = {
  open: boolean;
  triggerRef: RefObject<HTMLElement | null>;
  floatingRef: RefObject<HTMLElement | null>;
  placement?: FloatingPlacement;
  offset?: number;
  matchWidth?: boolean;
};

export type FloatingPositionResult = {
  style: CSSProperties;
  side: "top" | "bottom";
};

const VIEWPORT_PAD = 8;

/**
 * Pure floating-overlay position solver with symmetric viewport clamping
 * `[VIEWPORT_PAD, max(VIEWPORT_PAD, viewport - size - VIEWPORT_PAD)]` (N22).
 */
export function computeFloatingPosition(args: {
  rect: { top: number; bottom: number; left: number; width: number };
  floatW: number;
  floatH: number;
  vw: number;
  vh: number;
  placement: FloatingPlacement;
  offset: number;
  matchWidth: boolean;
}): FloatingPositionResult {
  const { rect, floatW, floatH, vw, vh, placement, offset, matchWidth } = args;
  const maxLeft = Math.max(VIEWPORT_PAD, vw - floatW - VIEWPORT_PAD);
  const maxTop = Math.max(VIEWPORT_PAD, vh - floatH - VIEWPORT_PAD);
  const clampTop = (t: number) => Math.max(VIEWPORT_PAD, Math.min(maxTop, t));
  const clampLeft = (l: number) => Math.max(VIEWPORT_PAD, Math.min(maxLeft, l));

  if (placement === "top") {
    const fitsTop = rect.top >= floatH + offset + VIEWPORT_PAD;
    const side: "top" | "bottom" = fitsTop ? "top" : "bottom";
    const rawTop = side === "top" ? rect.top - floatH - offset : rect.bottom + offset;
    const centeredLeft = rect.left + rect.width / 2 - floatW / 2;
    return {
      side,
      style: {
        top: clampTop(rawTop),
        left: clampLeft(centeredLeft),
        transformOrigin: side === "top" ? "bottom center" : "top center",
      },
    };
  }

  const spaceBelow = vh - rect.bottom;
  const spaceAbove = rect.top;
  const shouldFlip = spaceBelow < floatH + offset + VIEWPORT_PAD && spaceAbove > spaceBelow;
  const side: "top" | "bottom" = shouldFlip ? "top" : "bottom";
  const rawTop = side === "top" ? rect.top - floatH - offset : rect.bottom + offset;
  return {
    side,
    style: {
      top: clampTop(rawTop),
      left: clampLeft(rect.left),
      ...(matchWidth ? { width: rect.width } : {}),
      transformOrigin: side === "top" ? "bottom left" : "top left",
    },
  };
}

/**
 * Shared fixed-position portal placement with automatic viewport collision
 * flip/clamp and dynamic `transformOrigin`.
 */
export function useFloatingPosition({
  open,
  triggerRef,
  floatingRef,
  placement = "bottom-start",
  offset = 4,
  matchWidth = false,
}: FloatingPositionOptions): FloatingPositionResult {
  const [result, setResult] = useState<FloatingPositionResult>({
    style: { top: -9999, left: -9999 },
    side: placement === "top" ? "top" : "bottom",
  });

  const update = useCallback(() => {
    const trigger = triggerRef.current;
    if (!trigger) return;
    const rect = trigger.getBoundingClientRect();
    const floatEl = floatingRef.current;
    const floatW = matchWidth ? rect.width : floatEl?.offsetWidth ?? 200;
    const floatH = floatEl?.offsetHeight ?? (placement === "top" ? 32 : 224);
    setResult(
      computeFloatingPosition({
        rect,
        floatW,
        floatH,
        vw: window.innerWidth,
        vh: window.innerHeight,
        placement,
        offset,
        matchWidth,
      }),
    );
  }, [triggerRef, floatingRef, placement, offset, matchWidth]);

  useLayoutEffect(() => {
    if (!open) return;
    update();
    const raf = requestAnimationFrame(update);
    window.addEventListener("resize", update);
    window.addEventListener("scroll", update, true);
    return () => {
      cancelAnimationFrame(raf);
      window.removeEventListener("resize", update);
      window.removeEventListener("scroll", update, true);
    };
  }, [open, update]);

  return result;
}
