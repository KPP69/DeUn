import { beforeEach, describe, expect, it, vi } from "vitest";

type CloseEvent = { preventDefault: () => void };
type CloseHandler = (event: CloseEvent) => void | Promise<void>;

let capturedHandler: CloseHandler | null = null;
const unlistenMock = vi.fn();
const destroyMock = vi.fn<() => Promise<void>>().mockResolvedValue(undefined);
const onCloseRequestedMock = vi.fn<(handler: CloseHandler) => Promise<() => void>>(
  async (handler) => {
    capturedHandler = handler;
    return unlistenMock;
  },
);

vi.mock("@tauri-apps/api/window", () => ({
  getCurrentWindow: () => ({
    onCloseRequested: onCloseRequestedMock,
    destroy: destroyMock,
  }),
}));

import {
  EXIT_CONFIRM_DIALOG,
  attachWindowCloseGuard,
  confirmWindowClose,
} from "../useWindowCloseGuard";

describe("useWindowCloseGuard", () => {
  beforeEach(() => {
    capturedHandler = null;
    unlistenMock.mockClear();
    destroyMock.mockClear();
    onCloseRequestedMock.mockClear();
    vi.stubGlobal("window", { __TAURI_INTERNALS__: {} });
  });

  it("uses the requested simple Chinese confirmation dialog copy", () => {
    expect(EXIT_CONFIRM_DIALOG).toEqual({
      title: "确认退出DeUn吗？",
      confirmText: "确认",
      cancelText: "取消",
      tone: "danger",
    });
  });

  it("skips registration outside a Tauri runtime", () => {
    vi.stubGlobal("window", {});
    const allowCloseRef = { current: false };
    const cleanup = attachWindowCloseGuard(allowCloseRef, vi.fn());
    expect(onCloseRequestedMock).not.toHaveBeenCalled();
    cleanup();
  });

  it("prevents close and opens dialog, cancel does not destroy, confirm destroys and disables guard", async () => {
    const allowCloseRef = { current: false };
    let closeConfirmOpen = false;

    const cleanup = attachWindowCloseGuard(allowCloseRef, () => {
      closeConfirmOpen = true;
    });
    await Promise.resolve();

    expect(onCloseRequestedMock).toHaveBeenCalledTimes(1);
    expect(capturedHandler).not.toBeNull();

    // 1. Window close button triggers preventDefault and opens confirm dialog
    const firstEvent = { preventDefault: vi.fn() };
    await capturedHandler!(firstEvent);
    expect(firstEvent.preventDefault).toHaveBeenCalledTimes(1);
    expect(closeConfirmOpen).toBe(true);

    // 2. Cancel closes dialog without destroying window
    closeConfirmOpen = false;
    expect(destroyMock).not.toHaveBeenCalled();

    // 3. Subsequent close request is still intercepted before confirmation
    const secondEvent = { preventDefault: vi.fn() };
    await capturedHandler!(secondEvent);
    expect(secondEvent.preventDefault).toHaveBeenCalledTimes(1);
    expect(closeConfirmOpen).toBe(true);

    // 4. Confirm sets guard and destroys window
    await confirmWindowClose(allowCloseRef);
    expect(destroyMock).toHaveBeenCalledTimes(1);

    // 5. After confirm, a subsequent close event is not prevented
    const finalEvent = { preventDefault: vi.fn() };
    await capturedHandler!(finalEvent);
    expect(finalEvent.preventDefault).not.toHaveBeenCalled();

    // 6. Cleanup unlistens
    cleanup();
    expect(unlistenMock).toHaveBeenCalledTimes(1);
  });

  it("resets allowCloseRef when destroy() rejects so the next close still prompts", async () => {
    const allowCloseRef = { current: false };
    const onRequestConfirm = vi.fn();

    const cleanup = attachWindowCloseGuard(allowCloseRef, onRequestConfirm);
    await Promise.resolve();

    const boom = new Error("destroy failed");
    destroyMock.mockRejectedValueOnce(boom);

    await expect(confirmWindowClose(allowCloseRef)).rejects.toBe(boom);
    expect(allowCloseRef.current).toBe(false);

    const nextEvent = { preventDefault: vi.fn() };
    await capturedHandler!(nextEvent);
    expect(nextEvent.preventDefault).toHaveBeenCalledTimes(1);
    expect(onRequestConfirm).toHaveBeenCalledTimes(1);

    cleanup();
  });

  it("handles onCloseRequested rejection without unhandled promise rejection", async () => {
    const boom = new Error("listen failed");
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    onCloseRequestedMock.mockRejectedValueOnce(boom);

    const cleanup = attachWindowCloseGuard({ current: false }, vi.fn());
    await Promise.resolve();
    await Promise.resolve();

    expect(errSpy).toHaveBeenCalledWith(boom);
    errSpy.mockRestore();
    cleanup();
  });

  it("unlistens immediately if cleaned up before onCloseRequested resolves", async () => {
    let resolveListen!: (fn: () => void) => void;
    onCloseRequestedMock.mockImplementationOnce(
      () =>
        new Promise<() => void>((resolve) => {
          resolveListen = resolve;
        }),
    );

    const lateUnlisten = vi.fn();
    const cleanup = attachWindowCloseGuard({ current: false }, vi.fn());
    cleanup();
    resolveListen(lateUnlisten);
    await Promise.resolve();

    expect(lateUnlisten).toHaveBeenCalledTimes(1);
  });
});
