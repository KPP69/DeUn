import { Icon, UnstyledButton } from "./ui";
import { effectiveMaxConsoleHeight, useConsoleStore } from "../store/useConsoleStore";
import { useToastStore } from "../store/useToastStore";

/** Toast stack anchored bottom-right, automatically clearing the open ConsoleDrawer. */
export default function Toast() {
  const toasts = useToastStore((s) => s.toasts);
  const dismiss = useToastStore((s) => s.dismiss);
  const consoleOpen = useConsoleStore((s) => s.consoleOpen);
  const consoleHeight = useConsoleStore((s) => s.consoleHeight);

  if (toasts.length === 0) return null;
  return (
    <div
      className="fixed right-5 z-ds-toast flex flex-col gap-2 w-80 max-h-[calc(100vh-72px)] overflow-hidden pointer-events-none"
      style={{ bottom: consoleOpen ? `calc(min(${Math.min(consoleHeight, effectiveMaxConsoleHeight())}px, 45vh) + 16px)` : 16 }}
    >
      {toasts.map((t) => {
        const isWarn = t.kind === "warn";
        return (
          <div
            key={t.id}
            role="status"
            className={`pointer-events-auto flex items-start gap-2 rounded-ds-sm border border-ds-line-strong border-l-[3px] ${
              isWarn ? "border-l-ds-warn" : "border-l-ds-down"
            } bg-ds-panel-2 px-3 py-2 text-[13px] text-ds-text-1 shadow-ds-popover`}
          >
            <Icon
              name="alert-circle"
              size={14}
              className={`mt-0.5 shrink-0 ${isWarn ? "text-ds-warn" : "text-ds-down"}`}
            />
            <span className="min-w-0 flex-1 break-words leading-snug">{t.message}</span>
            <UnstyledButton
              onClick={() => dismiss(t.id)}
              aria-label="关闭提示"
              className="shrink-0 p-0.5 rounded-ds-xs text-ds-text-3 hover:text-ds-text-1 hover:bg-ds-hover transition-colors ds-focus-ring"
            >
              <Icon name="close" size={12} />
            </UnstyledButton>
          </div>
        );
      })}
    </div>
  );
}
