import React, { useEffect, useRef } from "react";
import { createPortal } from "react-dom";
import { pushEscape } from "../../lib/escapeStack";
import Button from "./Button";
import Icon from "./Icon";

const FOCUSABLE_SELECTOR =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

/** Module-level LIFO stack of open modal IDs so Escape & Tab focus-trap
 * apply strictly to the top-most modal and body scroll restores on last close. */
const openModalStack: number[] = [];
export function hasOpenModal(): boolean {
  return openModalStack.length > 0;
}
let nextModalId = 1;
let savedBodyOverflow: string | null = null;

/**
 * Portal-mounted Modal with LIFO Escape stack, full Tab/Shift+Tab Focus Trap,
 * `z-ds-modal`, `rounded-ds-md`, and `shadow-ds-modal`.
 */
export default function Modal({
  open,
  title,
  onClose,
  children,
  footer,
  size = "md",
  widthClass,
}: {
  open: boolean;
  title: string;
  onClose: () => void;
  children: React.ReactNode;
  footer?: React.ReactNode;
  size?: "sm" | "md";
  widthClass?: string;
}) {
  const dialogRef = useRef<HTMLDivElement>(null);
  const backdropMouseDownRef = useRef(false);
  const prevFocus = useRef<Element | null>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    if (!open) return;
    const id = nextModalId++;
    if (openModalStack.length === 0) {
      savedBodyOverflow = document.body.style.overflow;
      document.body.style.overflow = "hidden";
    }
    openModalStack.push(id);
    prevFocus.current = document.activeElement;

    const dialog = dialogRef.current;
    if (dialog) {
      const firstFocusable = dialog.querySelector<HTMLElement>(FOCUSABLE_SELECTOR);
      (firstFocusable ?? dialog).focus();
    }

    const popEscape = pushEscape(() => onCloseRef.current());
    const onKey = (e: KeyboardEvent) => {
      if (openModalStack[openModalStack.length - 1] !== id) return;
      if (e.key === "Tab" && dialogRef.current) {
        const focusables = Array.from(
          dialogRef.current.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR),
        ).filter((el) => el.offsetParent !== null);
        if (focusables.length === 0) {
          e.preventDefault();
          dialogRef.current.focus();
          return;
        }
        const first = focusables[0];
        const last = focusables[focusables.length - 1];
        const active = document.activeElement as HTMLElement | null;
        if (e.shiftKey) {
          if (!active || active === first || !dialogRef.current.contains(active)) {
            e.preventDefault();
            last.focus();
          }
        } else if (!active || active === last || !dialogRef.current.contains(active)) {
          e.preventDefault();
          first.focus();
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => {
      popEscape();
      window.removeEventListener("keydown", onKey);
      const idx = openModalStack.lastIndexOf(id);
      if (idx >= 0) openModalStack.splice(idx, 1);
      if (openModalStack.length === 0 && savedBodyOverflow !== null) {
        document.body.style.overflow = savedBodyOverflow;
        savedBodyOverflow = null;
      }
      (prevFocus.current as HTMLElement | null)?.focus?.();
    };
  }, [open]);

  if (!open || typeof document === "undefined") return null;

  const width = widthClass ?? (size === "sm" ? "w-[420px]" : "w-[760px]");
  return createPortal(
    <div
      className="fixed inset-0 z-ds-modal flex items-center justify-center bg-ds-overlay/55 p-4"
      onMouseDown={(e) => {
        backdropMouseDownRef.current = e.target === e.currentTarget;
      }}
      onClick={(e) => {
        const startedOnBackdrop = backdropMouseDownRef.current;
        backdropMouseDownRef.current = false;
        if (e.target === e.currentTarget && startedOnBackdrop) {
          onClose();
        }
      }}
    >
      <div
        ref={dialogRef}
        tabIndex={-1}
        className={`bg-ds-panel-2 border border-ds-line-strong rounded-ds-md ${width} max-w-[94vw] max-h-[90vh] flex flex-col shadow-ds-modal focus:outline-none`}
        role="dialog"
        aria-modal="true"
        aria-label={title}
        onClick={(e) => e.stopPropagation()}
      >
        {(() => {
          const hasBody = children != null && children !== false;
          return (
            <>
              <div
                className={`flex items-center justify-between px-6 ${
                  hasBody ? "py-3.5 border-b border-ds-line/70" : "pt-5 pb-3"
                } shrink-0`}
              >
                <h2 className="text-base font-semibold text-ds-text-1">{title}</h2>
                <Button variant="ghost" size="sm" onClick={onClose} aria-label="关闭">
                  <Icon name="close" size={14} />
                </Button>
              </div>
              {hasBody && (
                <div className="px-6 py-4 overflow-y-auto [scrollbar-gutter:stable] min-h-0">
                  {children}
                </div>
              )}
              {footer && (
                <div
                  className={`px-6 ${
                    hasBody ? "py-3.5 border-t border-ds-line/70" : "pt-2 pb-5"
                  } shrink-0 flex justify-end gap-2.5`}
                >
                  {footer}
                </div>
              )}
            </>
          );
        })()}
      </div>
    </div>,
    document.body,
  );
}
