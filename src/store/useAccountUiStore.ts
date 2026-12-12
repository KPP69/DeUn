import { create } from "zustand";
import type { AccountView } from "../lib/types";

/**
 * Account modal + unsaved draft state. Lives in Zustand so switching
 * pages while the modal is open preserves the user's typed draft.
 * Cleared explicitly on close / cancel / successful save.
 */
type S = {
  modalOpen: boolean;
  editing: AccountView | null;
  label: string;
  exchangeId: string;
  makerFeePct: string;
  takerFeePct: string;
  values: Record<string, string>;
  openAdd: () => void;
  openEdit: (a: AccountView) => void;
  close: () => void;
  setLabel: (label: string) => void;
  setExchangeId: (exchangeId: string) => void;
  setMakerFeePct: (v: string) => void;
  setTakerFeePct: (v: string) => void;
  setFieldValue: (key: string, value: string) => void;
};

export const useAccountUiStore = create<S>((set) => ({
  modalOpen: false,
  editing: null,
  label: "",
  exchangeId: "",
  makerFeePct: "",
  takerFeePct: "",
  values: {},
  openAdd: () =>
    set({
      modalOpen: true,
      editing: null,
      label: "",
      exchangeId: "",
      makerFeePct: "",
      takerFeePct: "",
      values: {},
    }),
  openEdit: (a) =>
    set({
      modalOpen: true,
      editing: a,
      label: a.label,
      exchangeId: a.exchangeId,
      makerFeePct: a.makerFeePct && a.makerFeePct > 0 ? String(a.makerFeePct) : "",
      takerFeePct: a.takerFeePct && a.takerFeePct > 0 ? String(a.takerFeePct) : "",
      values: {},
    }),
  close: () =>
    set({
      modalOpen: false,
      editing: null,
      label: "",
      exchangeId: "",
      makerFeePct: "",
      takerFeePct: "",
      values: {},
    }),
  setLabel: (label) => set({ label }),
  setExchangeId: (exchangeId) => set({ exchangeId, values: {} }),
  setMakerFeePct: (makerFeePct) => set({ makerFeePct }),
  setTakerFeePct: (takerFeePct) => set({ takerFeePct }),
  setFieldValue: (key, value) =>
    set((s) => ({ values: { ...s.values, [key]: value } })),
}));
