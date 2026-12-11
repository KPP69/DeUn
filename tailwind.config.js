/** @type {import('tailwindcss').Config} */
// Every color is an RGB channel from src/styles/tokens.css, so the same
// class works in both themes (warm / dark) and at any alpha
// (`bg-ds-accent-soft/10`, `border-ds-line/50`). Components must use
// these semantic names, never raw hex.
const rgb = (name) => `rgb(var(--ds-${name}) / <alpha-value>)`;

export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        ds: {
          bg: rgb("bg"),
          "bg-2": rgb("bg-2"),
          panel: rgb("panel"),
          "panel-2": rgb("panel-2"),
          line: rgb("line"),
          "line-strong": rgb("line-strong"),
          "control-line": rgb("control-line"),
          "text-1": rgb("text-1"),
          "text-2": rgb("text-2"),
          "text-3": rgb("text-3"),
          accent: rgb("accent"),
          "accent-hover": rgb("accent-hover"),
          "accent-soft": rgb("accent-soft"),
          "accent-contrast": rgb("accent-contrast"),
          up: rgb("up"),
          "up-soft": rgb("up-soft"),
          down: rgb("down"),
          "down-hover": rgb("down-hover"),
          "down-soft": rgb("down-soft"),
          "down-contrast": rgb("down-contrast"),
          warn: rgb("warn"),
          "warn-soft": rgb("warn-soft"),
          info: rgb("info"),
          "info-soft": rgb("info-soft"),
          overlay: rgb("overlay"),
          "focus-ring": rgb("focus-ring"),
          hover: rgb("hover"),
          "hover-strong": rgb("hover-strong"),
          active: rgb("active"),
          "text-disabled": rgb("text-disabled"),
          "bg-disabled": rgb("bg-disabled"),
        },
      },
      fontFamily: {
        sans: ["-apple-system", "BlinkMacSystemFont", '"Segoe UI"', '"PingFang SC"', '"Microsoft YaHei UI"', '"Microsoft YaHei"', "system-ui", "sans-serif"],
        mono: ['"Cascadia Mono"', "Consolas", '"SF Mono"', "Menlo", "monospace"],
      },
      borderRadius: {
        "ds-xs": "var(--ds-radius-xs)",
        "ds-sm": "var(--ds-radius-sm)",
        "ds-md": "var(--ds-radius-md)",
        "ds-pill": "var(--ds-radius-pill)",
      },
      boxShadow: {
        card: "var(--ds-shadow-card)",
        "ds-card": "var(--ds-shadow-card)",
        "ds-popover": "var(--ds-shadow-popover)",
        "ds-modal": "var(--ds-shadow-modal)",
      },
      zIndex: {
        "ds-sticky": "var(--ds-z-sticky)",
        "ds-drawer": "var(--ds-z-drawer)",
        "ds-modal": "var(--ds-z-modal)",
        "ds-popover": "var(--ds-z-popover)",
        "ds-toast": "var(--ds-z-toast)",
        "ds-tooltip": "var(--ds-z-tooltip)",
      },
      transitionDuration: {
        "ds-press": "var(--ds-dur-press)",
        "ds-fast": "var(--ds-dur-fast)",
        "ds-normal": "var(--ds-dur-normal)",
      },
      transitionTimingFunction: {
        "ds-out": "var(--ds-ease-out)",
      },
    },
  },
  plugins: [],
};
