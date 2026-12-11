import React from "react";
import { Icon } from "./ui";
import { useToastStore } from "../store/useToastStore";

/** Toast stack below the single-row top bar (`z-ds-toast`). */
export default function Toast() {
  const toasts = useToastStore((s) => s.toasts);
  const dismiss = useToastStore((s) => s.dismiss);
  if (toasts.length === 0) return null;
  return (
    <div className="fixed top-[60px] right-5 z-ds-toast flex flex-col gap-2 w-80 pointer-events-none">
      {toasts.map((t) => {
        const isErr = t.kind === "error";
        return (
          <div
            key={t.id}
            role="status"
            className={`pointer-events-auto flex items-start gap-2 rounded-ds-sm border border-ds-line-strong border-l-[3px] ${
              isErr ? "border-l-ds-down" : "border-l-ds-up"
            } bg-ds-panel-2 px-3 py-2 text-[13px] text-ds-text-1 shadow-ds-popover`}
          >
            <Icon
              name={isErr ? "alert-circle" : "info"}
              size={14}
              className={`mt-0.5 shrink-0 ${isErr ? "text-ds-down" : "text-ds-up"}`}
            />
            <span className="min-w-0 flex-1 break-words leading-snug">{t.message}</span>
            <button
              type="button"
              onClick={() => dismiss(t.id)}
              aria-label="关闭提示"
              className="shrink-0 p-0.5 rounded-ds-xs text-ds-text-3 hover:text-ds-text-1 hover:bg-ds-hover transition-colors ds-focus-ring"
            >
              <Icon name="close" size={12} />
            </button>
          </div>
        );
      })}
    </div>
  );
}
