import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AccountLive, AccountView } from "../../lib/types";

const mockApi = vi.hoisted(() => ({
  listAccounts: vi.fn<() => Promise<AccountView[]>>(),
  getVaultStatus: vi.fn<() => Promise<string | null>>(),
  listAccountLive: vi.fn<() => Promise<AccountLive[]>>(),
  connectAccount: vi.fn<(id: string) => Promise<AccountLive>>(),
  disconnectAccount: vi.fn<(id: string) => Promise<void>>(),
  deleteAccount: vi.fn<(id: string) => Promise<void>>(),
  createAccount: vi.fn(),
  updateAccount: vi.fn(),
}));

vi.mock("../../lib/tauri", () => ({
  api: mockApi,
}));

import { useAccountStore } from "../useAccountStore";
import { useConsoleStore } from "../useConsoleStore";
import { useLiveStore } from "../useLiveStore";

function makeAccount(id: string): AccountView {
  return {
    id,
    label: `acct-${id}`,
    exchangeId: "hyperliquid",
    maskedIdentifier: "0x1234...abcd",
    status: "active",
    credentialConfigured: true,
    makerFeePct: 0.02,
    takerFeePct: 0.05,
    createdAt: 1_000,
    updatedAt: 1_000,
  };
}

function makeLive(accountId: string): AccountLive {
  return {
    accountId,
    adapterId: "hyperliquid",
    status: "connected",
    latencyMs: 12,
    equityUsd: 1_000,
    availableUsd: 900,
    pnlUsd: 0,
    currency: "USD",
    positions: [],
    error: null,
    source: "ws",
    degraded: false,
    walletKey: null,
    ts: 2_000,
  };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe("useAccountStore connect generation guard", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.clearAllMocks();
    mockApi.listAccounts.mockResolvedValue([]);
    mockApi.getVaultStatus.mockResolvedValue(null);
    mockApi.listAccountLive.mockResolvedValue([]);
    mockApi.disconnectAccount.mockResolvedValue(undefined);
    mockApi.deleteAccount.mockResolvedValue(undefined);
    useLiveStore.setState({ live: {}, removedAt: {} });
    useConsoleStore.setState({ logs: [] });
    useAccountStore.setState({
      accounts: [makeAccount("acc-1")],
      loading: false,
      error: null,
      listError: null,
      busyById: {},
    });
  });

  afterEach(() => {
    vi.runOnlyPendingTimers();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("populates useLiveStore.live when connect completes without intervening disconnect or remove", async () => {
    const liveSnap = makeLive("acc-1");
    mockApi.connectAccount.mockResolvedValue(liveSnap);

    const ok = await useAccountStore.getState().connect("acc-1", true);
    vi.runAllTimers();
    expect(ok).toBe(true);
    expect(useLiveStore.getState().live["acc-1"]).toBeDefined();
    expect(useLiveStore.getState().live["acc-1"]?.accountId).toBe("acc-1");
  });

  it("does not repopulate useLiveStore.live when an in-flight connect resolves after disconnect", async () => {
    const setLiveSpy = vi.spyOn(useLiveStore.getState(), "setLive");
    const pendingConnect = deferred<AccountLive>();
    mockApi.connectAccount.mockReturnValue(pendingConnect.promise);

    const connectPromise = useAccountStore.getState().connect("acc-1", true);
    const disconnected = await useAccountStore.getState().disconnect("acc-1");
    expect(disconnected).toBe(true);
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();

    pendingConnect.resolve(makeLive("acc-1"));
    const connected = await connectPromise;
    vi.runAllTimers();

    expect(connected).toBe(false);
    expect(setLiveSpy).not.toHaveBeenCalled();
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();
  });

  it("does not repopulate useLiveStore.live when an in-flight connect resolves after remove", async () => {
    const setLiveSpy = vi.spyOn(useLiveStore.getState(), "setLive");
    const pendingConnect = deferred<AccountLive>();
    mockApi.connectAccount.mockReturnValue(pendingConnect.promise);

    const connectPromise = useAccountStore.getState().connect("acc-1", true);
    const removed = await useAccountStore.getState().remove("acc-1");
    expect(removed).toBe(true);
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();
    expect(useAccountStore.getState().accounts).toEqual([]);

    pendingConnect.resolve(makeLive("acc-1"));
    const connected = await connectPromise;
    vi.runAllTimers();

    expect(connected).toBe(false);
    expect(setLiveSpy).not.toHaveBeenCalled();
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();
  });

  it("does not repopulate useLiveStore.live when an in-flight connect resolves after credential update", async () => {
    const setLiveSpy = vi.spyOn(useLiveStore.getState(), "setLive");
    const pendingConnect = deferred<AccountLive>();
    mockApi.connectAccount.mockReturnValue(pendingConnect.promise);

    const connectPromise = useAccountStore.getState().connect("acc-1", true);
    const updated = await useAccountStore
      .getState()
      .update("acc-1", "Main", "hyperliquid", { apiKey: "new-key" }, undefined, undefined);
    expect(updated).toBe(true);
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();

    pendingConnect.resolve(makeLive("acc-1"));
    const connected = await connectPromise;
    vi.runAllTimers();

    expect(connected).toBe(false);
    expect(setLiveSpy).not.toHaveBeenCalled();
    expect(useLiveStore.getState().live["acc-1"]).toBeUndefined();
  });

  it("deduplicates concurrent connect calls via single-flight and tracks global busyById", async () => {
    const pending = deferred<AccountLive>();
    mockApi.connectAccount.mockReturnValue(pending.promise);

    const p1 = useAccountStore.getState().connect("acc-1", true);
    const p2 = useAccountStore.getState().connect("acc-1", true);
    expect(p1).toBe(p2);
    expect(mockApi.connectAccount).toHaveBeenCalledTimes(1);
    expect(useAccountStore.getState().busyById["acc-1"]).toBe("connect");

    pending.resolve(makeLive("acc-1"));
    const [r1, r2] = await Promise.all([p1, p2]);
    expect(r1).toBe(true);
    expect(r2).toBe(true);
    expect(useAccountStore.getState().busyById["acc-1"]).toBeUndefined();
  });

  it("retries autoConnect after transient network failure but not after permanent missing credential error", async () => {
    mockApi.listAccounts.mockResolvedValue([makeAccount("acc-transient")]);
    mockApi.connectAccount
      .mockRejectedValueOnce(new Error("request timeout"))
      .mockResolvedValueOnce(makeLive("acc-transient"));

    await useAccountStore.getState().fetchAll();
    await Promise.resolve();
    expect(mockApi.connectAccount).toHaveBeenCalledTimes(1);

    await useAccountStore.getState().fetchAll();
    await vi.runAllTimersAsync();
    expect(mockApi.connectAccount).toHaveBeenCalledTimes(2);
    expect(useLiveStore.getState().live["acc-transient"]).toBeDefined();

    mockApi.listAccounts.mockResolvedValue([makeAccount("acc-missing")]);
    mockApi.connectAccount.mockClear();
    mockApi.connectAccount.mockRejectedValue(new Error("missing credential"));

    await useAccountStore.getState().fetchAll();
    await Promise.resolve();
    expect(mockApi.connectAccount).toHaveBeenCalledTimes(1);

    await useAccountStore.getState().fetchAll();
    await Promise.resolve();
    expect(mockApi.connectAccount).toHaveBeenCalledTimes(1);
  });

  it("logs once when getVaultStatus rejects and resets deduplication after recovery", async () => {
    mockApi.getVaultStatus.mockRejectedValue(new Error("ipc channel closed"));

    await useAccountStore.getState().fetchAll();
    await useAccountStore.getState().fetchAll();

    const firstLogs = useConsoleStore
      .getState()
      .logs.filter((l) => l.message.includes("检查 Vault 状态失败"));
    expect(firstLogs).toHaveLength(1);
    expect(firstLogs[0]?.message).toContain("ipc channel closed");

    // Recovery clears lastVaultErrorLogged so a subsequent failure logs again.
    mockApi.getVaultStatus.mockResolvedValue(null);
    await useAccountStore.getState().fetchAll();

    mockApi.getVaultStatus.mockRejectedValue(new Error("ipc channel closed"));
    await useAccountStore.getState().fetchAll();

    const afterRecoveryLogs = useConsoleStore
      .getState()
      .logs.filter((l) => l.message.includes("检查 Vault 状态失败"));
    expect(afterRecoveryLogs).toHaveLength(2);
  });
});
