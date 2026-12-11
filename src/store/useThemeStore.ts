import { create } from "zustand";

export type ThemeName = "dark" | "warm";

const KEY = "desss.theme";

/** Read the persisted theme; default is dark for long-session comfort. */
function readInitial(): ThemeName {
  try {
    const v = localStorage.getItem(KEY);
    if (v === "dark" || v === "warm") return v;
    if (v === "light") {
      try {
        localStorage.setItem(KEY, "warm");
      } catch {
        // ignore storage errors
      }
      return "warm";
    }
  } catch {
    // ignore storage errors
  }
  return "dark";
}

function apply(t: ThemeName) {
  if (typeof document !== "undefined") {
    document.documentElement.dataset.theme = t;
  }
}

type S = {
  theme: ThemeName;
  setTheme: (t: ThemeName) => void;
};

export const useThemeStore = create<S>((set) => {
  const initial = readInitial();
  apply(initial);
  return {
    theme: initial,
    setTheme: (theme) => {
      try {
        localStorage.setItem(KEY, theme);
      } catch {
        // ignore storage errors
      }
      apply(theme);
      set({ theme });
    },
  };
});
