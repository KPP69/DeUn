import React from "react";
import { useThemeStore, type ThemeName } from "../store/useThemeStore";

const OPTIONS: {
  value: ThemeName;
  label: string;
  preview: {
    bg: string;
    panel: string;
    panel2: string;
    line: string;
    accent: string;
    text: string;
    muted: string;
  };
}[] = [
  {
    value: "dark",
    label: "深色（默认）",
    preview: {
      bg: "#0B0E11",
      panel: "#11161B",
      panel2: "#181F26",
      line: "#222B35",
      accent: "#2EC4B6",
      text: "#C6CFD9",
      muted: "#7E8D9D",
    },
  },
  {
    value: "warm",
    label: "暖纸",
    preview: {
      bg: "#E7E0D2",
      panel: "#EFE9DC",
      panel2: "#F6F2E8",
      line: "#D1C7B3",
      accent: "#8E5924",
      text: "#29221A",
      muted: "#6C5E4C",
    },
  },
];

function MiniPreview({ p }: { p: (typeof OPTIONS)[number]["preview"] }) {
  return (
    <div
      className="h-14 w-full rounded-ds-sm overflow-hidden border flex"
      style={{ backgroundColor: p.bg, borderColor: p.line }}
      aria-hidden="true"
    >
      {/* Sidebar */}
      <div
        className="w-6 h-full border-r flex flex-col gap-1.5 p-1.5"
        style={{ backgroundColor: p.panel, borderColor: p.line }}
      >
        <span className="h-1.5 w-3 rounded-full" style={{ backgroundColor: p.accent }} />
        <span className="h-1 w-2.5 rounded-full" style={{ backgroundColor: p.muted, opacity: 0.6 }} />
        <span className="h-1 w-2.5 rounded-full" style={{ backgroundColor: p.muted, opacity: 0.4 }} />
      </div>
      {/* Main area */}
      <div className="flex-1 flex flex-col">
        <div
          className="h-3.5 border-b flex items-center justify-between px-2"
          style={{ backgroundColor: p.panel, borderColor: p.line }}
        >
          <span className="h-1 w-6 rounded-full" style={{ backgroundColor: p.text, opacity: 0.8 }} />
          <span className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: p.accent }} />
        </div>
        <div className="flex-1 p-1.5 flex flex-col gap-1">
          <div
            className="h-2.5 rounded-[2px] flex items-center justify-between px-1.5"
            style={{ backgroundColor: p.panel2 }}
          >
            <span className="h-1 w-8 rounded-full" style={{ backgroundColor: p.text, opacity: 0.7 }} />
            <span className="h-1 w-3 rounded-full" style={{ backgroundColor: p.accent }} />
          </div>
          <div
            className="h-2.5 rounded-[2px] flex items-center justify-between px-1.5"
            style={{ backgroundColor: p.panel }}
          >
            <span className="h-1 w-6 rounded-full" style={{ backgroundColor: p.muted, opacity: 0.7 }} />
            <span className="h-1 w-4 rounded-full" style={{ backgroundColor: p.muted, opacity: 0.5 }} />
          </div>
        </div>
      </div>
    </div>
  );
}

export default function ThemeSwitcher() {
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);
  return (
    <div className="grid grid-cols-2 gap-3" role="group" aria-label="外观主题">
      {OPTIONS.map((o) => {
        const active = theme === o.value;
        return (
          <button
            key={o.value}
            type="button"
            onClick={() => setTheme(o.value)}
            aria-pressed={active}
            className={`rounded-ds-md border p-2.5 text-left transition-colors ds-focus-ring ${
              active
                ? "border-ds-accent bg-ds-accent-soft/10"
                : "border-ds-line bg-ds-bg-2/50 hover:border-ds-line-strong"
            }`}
          >
            <MiniPreview p={o.preview} />
            <div className="mt-2 flex items-center justify-between gap-2">
              <div className="min-w-0">
                <div
                  className={`text-xs font-medium truncate ${
                    active ? "text-ds-accent" : "text-ds-text-1"
                  }`}
                >
                  {o.label}
                </div>
              </div>
              {active && <span className="h-2 w-2 rounded-full bg-ds-accent shrink-0" />}
            </div>
          </button>
        );
      })}
    </div>
  );
}
