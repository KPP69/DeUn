import { beforeEach, describe, expect, it, vi } from "vitest";
import type React from "react";

const invokeMock = vi.fn();
vi.mock("@tauri-apps/api/core", () => ({
  invoke: (...args: unknown[]) => invokeMock(...args),
}));

vi.mock("@tauri-apps/api/event", () => ({
  listen: vi.fn(),
}));

describe("PR 4 Part B frontend regressions", () => {
  beforeEach(() => {
    invokeMock.mockReset();
    invokeMock.mockResolvedValue([]);
  });

  it("tauri.ts listOrderRecords and listOrderFills explicitly pick { limit, sinceTs } and strip extraneous keys", async () => {
    const { api } = await import("../lib/tauri");

    const dirtyOpts = {
      limit: 50,
      sinceTs: 1_700_000_000_000,
      extraKey: "should-be-stripped",
      __proto__: { polluted: true },
    } as unknown as { limit?: number; sinceTs?: number };

    await api.listOrderRecords(dirtyOpts);
    expect(invokeMock).toHaveBeenLastCalledWith("list_order_records", {
      limit: 50,
      sinceTs: 1_700_000_000_000,
    });
    const lastRecordArgs = invokeMock.mock.calls[invokeMock.mock.calls.length - 1]?.[1] as Record<string, unknown>;
    expect(Object.keys(lastRecordArgs).sort()).toEqual(["limit", "sinceTs"]);

    await api.listOrderFills(dirtyOpts);
    expect(invokeMock).toHaveBeenLastCalledWith("list_order_fills", {
      limit: 50,
      sinceTs: 1_700_000_000_000,
    });
    const lastFillArgs = invokeMock.mock.calls[invokeMock.mock.calls.length - 1]?.[1] as Record<string, unknown>;
    expect(Object.keys(lastFillArgs).sort()).toEqual(["limit", "sinceTs"]);

    await api.listOrderRecords({
      limit: undefined,
      sinceTs: 42,
      ignored: true,
    } as unknown as { limit?: number; sinceTs?: number });
    expect(invokeMock).toHaveBeenLastCalledWith("list_order_records", { sinceTs: 42 });

    await api.listOrderFills(undefined);
    expect(invokeMock).toHaveBeenLastCalledWith("list_order_fills", {});
  });

  it("ConfirmDialog synchronous busyRef guard fires onConfirm only once on rapid double-click and resets on settle/close", async () => {
    vi.resetModules();

    const refs: Array<{ current: unknown }> = [];
    const states: unknown[] = [];
    const effects: Array<() => void | (() => void)> = [];
    let refIdx = 0;
    let stateIdx = 0;

    vi.doMock("react", async () => {
      const actual = await vi.importActual<typeof import("react")>("react");
      return {
        ...actual,
        useRef: <T,>(init: T) => {
          const i = refIdx++;
          if (!(i in refs)) refs[i] = { current: init };
          return refs[i] as React.MutableRefObject<T>;
        },
        useState: <T,>(init: T) => {
          const i = stateIdx++;
          if (!(i in states)) states[i] = init;
          const set = (next: T | ((prev: T) => T)) => {
            states[i] = typeof next === "function" ? (next as (p: T) => T)(states[i] as T) : next;
          };
          return [states[i] as T, set] as const;
        },
        useEffect: (fn: () => void | (() => void)) => {
          effects.push(fn);
        },
      };
    });

    const { default: ConfirmDialog } = await import("../components/ui/ConfirmDialog");

    const resolvers: Array<() => void> = [];
    const onConfirm = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          resolvers.push(resolve);
        }),
    );
    const onCancel = vi.fn();

    const render = (open: boolean) => {
      refIdx = 0;
      stateIdx = 0;
      effects.length = 0;
      return ConfirmDialog({
        open,
        title: "Confirm",
        message: "Are you sure?",
        onConfirm,
        onCancel,
      });
    };

    const getConfirmOnClick = (node: React.ReactElement): (() => Promise<void>) => {
      const footer = node.props.footer as React.ReactElement;
      const children = footer.props.children as React.ReactElement[];
      return children[1].props.onClick as () => Promise<void>;
    };

    // Rapid synchronous double-click before React commits setBusy(true)
    const tree1 = render(true);
    const confirmClick = getConfirmOnClick(tree1);
    const p1 = confirmClick();
    const p2 = confirmClick();
    expect(onConfirm).toHaveBeenCalledTimes(1);

    // Resolve and verify finally resets busyRef so a later confirm can run
    resolvers.shift()?.();
    await Promise.all([p1, p2]);

    const p3 = confirmClick();
    expect(onConfirm).toHaveBeenCalledTimes(2);
    resolvers.shift()?.();
    await p3;

    // Closing dialog resets busyRef even if an earlier call was still pending
    const p4 = confirmClick();
    expect(onConfirm).toHaveBeenCalledTimes(3);
    render(false);
    for (const fx of effects) fx();
    const p5 = confirmClick();
    expect(onConfirm).toHaveBeenCalledTimes(4);
    while (resolvers.length > 0) resolvers.shift()?.();
    await Promise.all([p4, p5]);

    vi.doUnmock("react");
  });
});
