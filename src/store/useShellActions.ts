import type { ReactNode } from "react";
import { create } from "zustand";
import type { PageKey } from "./useAppStore";

/**
 * Page-to-toolbar channel: every page registers its 48px AppShell
 * toolbar left/right content in useLayoutEffect and unregisters on unmount.
 */
export type ShellContent = {
  left?: ReactNode;
  right?: ReactNode;
};

type S = {
  byPage: Partial<Record<PageKey, ShellContent>>;
  register: (page: PageKey, content: ShellContent) => void;
  unregister: (page: PageKey) => void;
};

export const useShellActions = create<S>((set) => ({
  byPage: {},
  register: (page, content) =>
    set((s) => ({ byPage: { ...s.byPage, [page]: content } })),
  unregister: (page) =>
    set((s) => {
      const byPage = { ...s.byPage };
      delete byPage[page];
      return { byPage };
    }),
}));
