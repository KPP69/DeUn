import { create } from "zustand";
import { api } from "../lib/tauri";
import type { AccountView, CredentialMap } from "../lib/types";
import { useConsoleStore } from "./useConsoleStore";
import { useLiveStore } from "./useLiveStore";
import { toast } from "./useToastStore";

/**
 * Account metadata only. Credentials are never stored here — they exist
 * briefly in the modal's local state during submit and then only in the
 * Rust vault. No persistence middleware is used on purpose.
 *
 * Background failures (list load, vault status, delete) go to the bottom
 * console only — never a banner above the list. `error` is kept solely
 * for the add/edit modal, which shows it inside the dialog.
 *
 * Live sync lives here too (Phase 2, I11): hydrate + auto-connect run
 * with the list load, so the page only reads state. A manual connect /
 * disconnect failure toasts the backend's own words (F1); the
 * background auto-connect stays silent so a bad credential does not
 * pop a toast on every load.
 */
type AccountState = {
  accounts: AccountView[];
  loading: boolean;
  error: string | null;
  /** Last list-load failure (F3): the page shows it as its error
   * state with a retry. Null on every successful load. */
  listError: string | null;
  fetchAll: () => Promise<void>;
  create: (
    label: string,
    exchangeId: string,
    credentials: CredentialMap,
    makerFeePct?: number,
    takerFeePct?: number,
  ) => Promise<boolean>;
  update: (
    id: string,
    label: string,
    exchangeId: string,
    credentials: CredentialMap | null,
    makerFeePct?: number,
    takerFeePct?: number,
  ) => Promise<boolean>;
  remove: (id: string) => Promise<boolean>;
  /** True when the account is live afterwards (failures toast inside, unless silent). */
  connect: (id: string, silent?: boolean) => Promise<boolean>;
  /** True when the disconnect call succeeded. */
  disconnect: (id: string) => Promise<boolean>;
  hydrateLive: () => Promise<void>;
};

function errText(e: unknown): string {
  return typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
}

function consoleError(message: string) {
  useConsoleStore.getState().addLog({ ts: Date.now(), level: "error", source: "账户", message });
}

/** Last vault-init error already reported, so a refresh does not re-log it. */
let lastVaultErrorLogged: string | null = null;

/** Accounts already tried this session: a failed auto-connect is never
 * retried by the list reload, only by the manual 连接 button. */
const connectTried = new Set<string>();

/** Per-account generation counter so an in-flight connect() completing after
 * disconnect() or remove() cannot resurrect the account in useLiveStore. */
const connectGenById = new Map<string, number>();

function bumpConnectGen(id: string): number {
  const next = (connectGenById.get(id) ?? 0) + 1;
  connectGenById.set(id, next);
  return next;
}

export const useAccountStore = create<AccountState>((set, get) => {
  /** Monotonic generation counter to drop stale in-flight fetchAll() responses. */
  let fetchGen = 0;

  /** Hydrate live snapshots while honoring an optional `fetchAll` generation guard. */
  const runHydrateLive = async (expectedGen?: number) => {
    try {
      const requestStartedAt = Date.now();
      const list = await api.listAccountLive();
      if (expectedGen !== undefined && expectedGen !== fetchGen) return;
      useLiveStore.getState().hydrateLiveBatch(list, requestStartedAt);
    } catch {
      // Live states hydrate again on the next list load.
    }
  };

  /** Connect every credentialed account that is not already live.
   * Runs after the list + live hydration; also after create/update
   * (they reload the list). */
  const autoConnect = () => {
    const live = useLiveStore.getState().live;
    for (const a of get().accounts) {
      if (!a.credentialConfigured) continue;
      if (live[a.id]) {
        connectTried.add(a.id);
        continue;
      }
      if (connectTried.has(a.id)) continue;
      connectTried.add(a.id);
      void get().connect(a.id, true);
    }
  };

  return {
    accounts: [],
    loading: false,
    error: null,
    listError: null,
    fetchAll: async () => {
      const gen = ++fetchGen;
      set({ loading: true });
      try {
        const [accounts, vaultError] = await Promise.all([
          api.listAccounts(),
          api.getVaultStatus().catch(() => null),
        ]);
        if (gen !== fetchGen) return;
        if (vaultError && vaultError !== lastVaultErrorLogged) {
          lastVaultErrorLogged = vaultError;
          consoleError(
            `Vault 初始化失败，账户凭证功能不可用：${vaultError}（原有 vault 文件未被修改，请检查 data 目录下的 vault.key / vault.enc）`
          );
        } else if (!vaultError) {
          lastVaultErrorLogged = null;
        }
        set({ accounts, error: null, listError: null, loading: false });
        await runHydrateLive(gen);
        if (gen !== fetchGen) return;
        autoConnect();
      } catch (e) {
        if (gen !== fetchGen) return;
        consoleError(`加载账户列表失败：${errText(e)}`);
        set({ loading: false, listError: errText(e) });
      }
    },
    create: async (label, exchangeId, credentials, makerFeePct, takerFeePct) => {
      try {
        await api.createAccount(label, exchangeId, credentials, makerFeePct, takerFeePct);
        await get().fetchAll();
        return true;
      } catch (e) {
        set({ error: errText(e) });
        return false;
      }
    },
    update: async (id, label, exchangeId, credentials, makerFeePct, takerFeePct) => {
      try {
        await api.updateAccount(id, label, exchangeId, credentials, makerFeePct, takerFeePct);
        connectTried.delete(id);
        const hasCredentialValues =
          credentials !== null &&
          Object.values(credentials).some((v) => String(v ?? "").trim() !== "");
        if (hasCredentialValues) {
          bumpConnectGen(id);
          useLiveStore.getState().removeLive(id);
        }
        await get().fetchAll();
        return true;
      } catch (e) {
        set({ error: errText(e) });
        return false;
      }
    },
    remove: async (id) => {
      bumpConnectGen(id);
      try {
        await api.deleteAccount(id);
        ++fetchGen;
        connectGenById.delete(id);
        connectTried.delete(id);
        useLiveStore.getState().removeLive(id);
        set((s) => ({ accounts: s.accounts.filter((a) => a.id !== id) }));
        await get().fetchAll();
        return true;
      } catch (e) {
        // User-initiated delete (F3): the failure toasts verbatim
        // (and still goes to the console, as before).
        consoleError(`删除账户失败：${errText(e)}`);
        toast.error(errText(e));
        return false;
      }
    },
    connect: async (id, silent = false) => {
      const gen = bumpConnectGen(id);
      try {
        const a = await api.connectAccount(id);
        if (
          connectGenById.get(id) !== gen ||
          !get().accounts.some((acc) => acc.id === id)
        ) {
          return false;
        }
        useLiveStore.getState().setLive(a, true);
        return true;
      } catch (e) {
        // Backend logs the failure too; the manual button toasts it
        // (auto-connect passes silent so a bad credential does not
        // pop a toast on every list load).
        if (!silent) toast.error(errText(e));
        return false;
      }
    },
    disconnect: async (id) => {
      connectTried.add(id);
      bumpConnectGen(id);
      try {
        await api.disconnectAccount(id);
      } catch (e) {
        toast.error(errText(e));
        return false;
      }
      useLiveStore.getState().removeLive(id);
      return true;
    },
    hydrateLive: async () => {
      await runHydrateLive();
    },
  };
});
