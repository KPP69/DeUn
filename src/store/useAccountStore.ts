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
  loaded: boolean;
  loading: boolean;
  error: string | null;
  /** Last list-load failure (F3): the page shows it as its error
   * state with a retry. Null on every successful load. */
  listError: string | null;
  /** Per-account in-flight connect/disconnect state shared across pages. */
  busyById: Record<string, "connect" | "disconnect">;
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

/** Per-account in-flight promises for same-action single-flight deduplication. */
const inFlightConnect = new Map<string, Promise<boolean>>();
const inFlightDisconnect = new Map<string, Promise<boolean>>();

function bumpConnectGen(id: string): number {
  const next = (connectGenById.get(id) ?? 0) + 1;
  connectGenById.set(id, next);
  return next;
}

/** Returns true only for permanent missing-credential errors where autoConnect
 * should not retry until credentials are updated or the user manually connects. */
function isPermanentCredentialError(errMsg: string): boolean {
  const s = errMsg.toLowerCase();
  return (
    s.includes("未配置凭证") ||
    s.includes("凭证缺失") ||
    s.includes("missing credential") ||
    s.includes("credential not found") ||
    s.includes("no credential") ||
    s.includes("vault")
  );
}

export const useAccountStore = create<AccountState>((set, get) => {
  /** Monotonic generation counter to drop stale in-flight fetchAll() responses. */
  let fetchGen = 0;

  const setBusy = (id: string, kind: "connect" | "disconnect" | null) => {
    set((s) => {
      if (kind === null) {
        if (!(id in s.busyById)) return s;
        const next = { ...s.busyById };
        delete next[id];
        return { busyById: next };
      }
      if (s.busyById[id] === kind) return s;
      return { busyById: { ...s.busyById, [id]: kind } };
    });
  };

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
      if (!a.credentialConfigured) {
        connectTried.add(a.id);
        continue;
      }
      if (live[a.id]) {
        connectTried.add(a.id);
        continue;
      }
      if (connectTried.has(a.id) || inFlightConnect.has(a.id) || get().busyById[a.id]) continue;
      connectTried.add(a.id);
      void get().connect(a.id, true);
    }
  };

  return {
    accounts: [],
    loaded: false,
    loading: false,
    error: null,
    listError: null,
    busyById: {},
    fetchAll: async () => {
      const gen = ++fetchGen;
      set({ loading: true });
      try {
        const [accounts, vaultCheck] = await Promise.all([
          api.listAccounts(),
          api.getVaultStatus().then(
            (vaultError) => ({ ok: true as const, vaultError }),
            (err) => ({ ok: false as const, ipcError: errText(err) }),
          ),
        ]);
        if (gen !== fetchGen) return;
        if (!vaultCheck.ok) {
          const msg = `检查 Vault 状态失败：${vaultCheck.ipcError}`;
          if (msg !== lastVaultErrorLogged) {
            lastVaultErrorLogged = msg;
            consoleError(msg);
          }
        } else if (vaultCheck.vaultError && vaultCheck.vaultError !== lastVaultErrorLogged) {
          lastVaultErrorLogged = vaultCheck.vaultError;
          consoleError(
            `Vault 初始化失败，账户凭证功能不可用：${vaultCheck.vaultError}（原有 vault 文件未被修改，请检查 data 目录下的 vault.key / vault.enc）`
          );
        } else if (!vaultCheck.vaultError) {
          lastVaultErrorLogged = null;
        }
        set({ accounts, loaded: true, error: null, listError: null, loading: false });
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
          inFlightConnect.delete(id);
          setBusy(id, null);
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
      try {
        await api.deleteAccount(id);
        ++fetchGen;
        bumpConnectGen(id);
        connectGenById.delete(id);
        connectTried.delete(id);
        inFlightConnect.delete(id);
        inFlightDisconnect.delete(id);
        setBusy(id, null);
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
    connect: (id, silent = false) => {
      const existing = inFlightConnect.get(id);
      if (existing) return existing;
      const gen = bumpConnectGen(id);
      setBusy(id, "connect");
      const task = (async () => {
        try {
          const a = await api.connectAccount(id);
          if (
            connectGenById.get(id) !== gen ||
            !get().accounts.some((acc) => acc.id === id)
          ) {
            return false;
          }
          connectTried.add(id);
          useLiveStore.getState().setLive(a, true);
          return true;
        } catch (e) {
          const msg = errText(e);
          // Only keep permanent missing-credential errors in connectTried;
          // transient network/timeout failures are removed so autoConnect can retry.
          if (silent && connectGenById.get(id) === gen && !isPermanentCredentialError(msg)) {
            connectTried.delete(id);
          }
          // Backend logs the failure too; the manual button toasts it
          // (auto-connect passes silent so a bad credential does not
          // pop a toast on every list load).
          if (!silent) toast.error(msg);
          return false;
        } finally {
          if (connectGenById.get(id) === gen) {
            inFlightConnect.delete(id);
            setBusy(id, null);
          }
        }
      })();
      inFlightConnect.set(id, task);
      return task;
    },
    disconnect: (id) => {
      const existing = inFlightDisconnect.get(id);
      if (existing) return existing;
      connectTried.add(id);
      const gen = bumpConnectGen(id);
      inFlightConnect.delete(id);
      setBusy(id, "disconnect");
      const task = (async () => {
        try {
          await api.disconnectAccount(id);
        } catch (e) {
          toast.error(errText(e));
          return false;
        } finally {
          inFlightDisconnect.delete(id);
          if (connectGenById.get(id) === gen) {
            setBusy(id, null);
          }
        }
        if (connectGenById.get(id) === gen) {
          useLiveStore.getState().removeLive(id);
        }
        return true;
      })();
      inFlightDisconnect.set(id, task);
      return task;
    },
    hydrateLive: async () => {
      await runHydrateLive();
    },
  };
});
