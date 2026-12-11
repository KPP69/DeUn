import { create } from "zustand";

/**
 * Data page UI state: search input, submitted query, and selected venues.
 * Persists across page switches so returning keeps the user's filter.
 */
type S = {
  query: string;
  setQuery: (q: string) => void;
  submittedQuery: string;
  setSubmittedQuery: (q: string) => void;
  checked: string[];
  checkedInitialized: boolean;
  setChecked: (ids: string[]) => void;
  initChecked: (ids: string[]) => void;
};

export const useDataUiStore = create<S>((set, get) => ({
  query: "",
  setQuery: (query) => set({ query }),
  submittedQuery: "",
  setSubmittedQuery: (submittedQuery) => set({ submittedQuery }),
  checked: [],
  checkedInitialized: false,
  setChecked: (checked) => set({ checked }),
  initChecked: (ids) => {
    if (get().checkedInitialized) return;
    set({ checked: ids, checkedInitialized: true });
  },
}));
