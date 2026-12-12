import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readFileSync } from "node:fs";
import { computeCloseFractionQty } from "../src/components/trading/CloseConfirm";
import { matchGlobalShortcut } from "../src/App";
import { attachConsoleDragListeners } from "../src/components/ConsoleDrawer";
import { originLabel } from "../src/hooks/useTradingData";
import { KIND_LABEL, REASON_LABEL } from "../src/components/trading/StrategyRecordsSection";
import { validateSpreadForm } from "../src/components/strategy/spread/validate";
import { mergeBookUpdate, mergeLiveUpdate, useLiveStore } from "../src/store/useLiveStore";
import { useAccountStore } from "../src/store/useAccountStore";
import { api } from "../src/lib/tauri";
import {
  PARAM_KEYS,
  type AccountLive,
  type OrderBook,
  type SpreadParams,
  type StrategyFormValues,
} from "../src/lib/types";

function blankParams(
  overrides: Partial<Record<keyof SpreadParams, string>> = {},
): Record<keyof SpreadParams, string> {
  const out = {} as Record<keyof SpreadParams, string>;
  for (const k of PARAM_KEYS) out[k] = "";
  return { ...out, ...overrides };
}

function makeSpreadForm(
  paramOverrides: Partial<Record<keyof SpreadParams, string>> = {},
  overrides: Partial<Omit<StrategyFormValues, "params">> = {},
): StrategyFormValues {
  return {
    id: null,
    kind: "spread",
    mode: "auto",
    legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
    legB: { exchangeId: "entropy", accountId: "acc-b", symbol: "" },
    params: blankParams({
      marginPerLegUsd: "20",
      leverageA: "2",
      leverageB: "2",
      orderSliceFrac: "0.5",
      inventoryScaleBps: "5",
      inventoryFloorFrac: "0",
      autoPoolSize: "200",
      ...paramOverrides,
    }),
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

describe("v7 UI validation & boundary invariants", () => {
  it("f7_01: spread validator rejects autoPoolSize > 200 or < 0", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.integer({ min: -500, max: -1 }),
          fc.integer({ min: 201, max: 2000 }),
        ),
        (badPool) => {
          const sRes = validateSpreadForm(
            makeSpreadForm({ autoPoolSize: String(badPool) }),
            null,
            null,
          );
          expect(sRes.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_02: spread validator enforces orderSliceFrac in (0, 1]", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -10, max: 0, noNaN: true }),
          fc.double({ min: 1.001, max: 10, noNaN: true }),
        ),
        (badSlice) => {
          const res = validateSpreadForm(
            makeSpreadForm({ orderSliceFrac: String(badSlice) }),
            null,
            null,
          );
          expect(res.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_04: mergeLiveUpdate enforces monotonic ts and drops older out-of-order snapshots", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 1, max: 1_000_000 }), { minLength: 2, maxLength: 30 }),
        (timestamps) => {
          let state: AccountLive | undefined;
          let maxTs = 0;
          for (const ts of timestamps) {
            const snap: AccountLive = {
              accountId: "acc-1",
              adapterId: "hyperliquid",
              status: "connected",
              latencyMs: 12,
              equityUsd: ts,
              availableUsd: ts,
              pnlUsd: 0,
              currency: "USD",
              positions: [],
              error: null,
              source: "ws",
              degraded: false,
              ts,
            };
            state = mergeLiveUpdate(state, snap);
            if (ts > maxTs) maxTs = ts;
            expect(state.ts).toBe(maxTs);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_05: spread validator rejects choosing the same accountId for legA and legB", () => {
    fc.assert(
      fc.property(fc.string({ minLength: 1, maxLength: 24 }), (sameAcc) => {
        const sRes = validateSpreadForm(
          makeSpreadForm(
            {},
            {
              legA: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
              legB: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
            },
          ),
          null,
          null,
        );
        expect(sRes.ok).toBe(false);
      }),
      { numRuns: 50 },
    );
  });

  it("f7_06: mergeBookUpdate enforces monotonic ts and preserves non-empty BBO on empty reconnect frames", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            ts: fc.integer({ min: 1, max: 1_000_000 }),
            empty: fc.boolean(),
            bid: fc.double({ min: 1, max: 100_000, noNaN: true }),
          }),
          { minLength: 2, maxLength: 30 },
        ),
        (frames) => {
          let state: OrderBook | undefined;
          let maxTs = 0;
          let everHadBbo = false;
          for (const f of frames) {
            const next: OrderBook = {
              adapterId: "hyperliquid",
              symbol: "BTC",
              bids: f.empty ? [] : [[f.bid, 1]],
              asks: f.empty ? [] : [[f.bid + 1, 1]],
              ts: f.ts,
            };
            const accepted = state == null || f.ts >= state.ts;
            state = mergeBookUpdate(state, next);
            if (f.ts > maxTs) maxTs = f.ts;
            expect(state.ts).toBe(maxTs);
            if (accepted && !f.empty) everHadBbo = true;
            if (everHadBbo) {
              expect(state.bids.length).toBeGreaterThan(0);
              expect(state.asks.length).toBeGreaterThan(0);
            }
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_07: useAccountStore.remove clears deleted account from useLiveStore", async () => {
    const delSpy = vi.spyOn(api, "deleteAccount").mockResolvedValue(undefined);
    const listSpy = vi.spyOn(api, "listAccounts").mockResolvedValue([]);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([]);
    try {
      useLiveStore.setState({
        live: {
          "acc-del": {
            accountId: "acc-del",
            adapterId: "hyperliquid",
            status: "connected",
            latencyMs: 10,
            equityUsd: 100,
            availableUsd: 100,
            pnlUsd: 0,
            currency: "USD",
            positions: [],
            error: null,
            source: "ws",
            degraded: false,
            ts: 1000,
          },
          "acc-keep": {
            accountId: "acc-keep",
            adapterId: "entropy",
            status: "connected",
            latencyMs: 10,
            equityUsd: 200,
            availableUsd: 200,
            pnlUsd: 0,
            currency: "USD",
            positions: [],
            error: null,
            source: "ws",
            degraded: false,
            ts: 1000,
          },
        },
      });
      await useAccountStore.getState().remove("acc-del");
      const after = useLiveStore.getState().live;
      expect(after["acc-del"]).toBeUndefined();
      expect(after["acc-keep"]).toBeDefined();
    } finally {
      delSpy.mockRestore();
      listSpy.mockRestore();
      liveSpy.mockRestore();
    }
  });

});

describe("UI & Architecture Audit Invariants (5 fast-check properties)", () => {
  it("prop_close_confirm_fraction_bounded: fractional close qty is always finite, > 0, and <= target.qty", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 1e-6, max: 1e7, noNaN: true, noDefaultInfinity: true }),
        fc.constantFrom(0.25, 0.5, 0.75, 1),
        (qty, pct) => {
          const v = computeCloseFractionQty(qty, pct);
          expect(Number.isFinite(v)).toBe(true);
          expect(v).toBeGreaterThan(0);
          expect(v).toBeLessThanOrEqual(qty);
          expect(Number(String(v))).toBeLessThanOrEqual(qty);
          if (pct === 1) {
            expect(v).toBe(qty);
          }
        },
      ),
      { numRuns: 200 },
    );
  });

  it("prop_shortcuts_ignore_shift_and_alt: global shortcuts reject Shift/Alt and unmodified keys", () => {
    fc.assert(
      fc.property(
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("1", "2", "3", "4", "5", "6", "`", "a", "k"),
        fc.constantFrom("Digit1", "Backquote", "KeyK"),
        (ctrlKey, metaKey, altKey, shiftKey, key, code) => {
          const res = matchGlobalShortcut({ ctrlKey, metaKey, altKey, shiftKey, key, code });
          if (!(ctrlKey || metaKey) || altKey || shiftKey) {
            expect(res).toBeNull();
          } else if (key >= "1" && key <= "5") {
            expect(res).toEqual({ kind: "page", index: Number(key) - 1 });
          } else if (key === "`" || code === "Backquote") {
            expect(res).toEqual({ kind: "console" });
          } else {
            expect(res).toBeNull();
          }
        },
      ),
      { numRuns: 200 },
    );
  });

  it("prop_console_drag_unmount_zero_listener_leak: unmount or mouseup leaves zero window listeners and clamps height", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 160, max: 520 }),
        fc.integer({ min: 0, max: 1200 }),
        fc.array(fc.integer({ min: -500, max: 1500 }), { minLength: 1, maxLength: 12 }),
        fc.boolean(),
        (startH, startY, moveYs, endByUnmount) => {
          const listeners: Record<string, Set<EventListenerOrEventListenerObject>> = {
            mousemove: new Set(),
            mouseup: new Set(),
          };
          const fakeWindow = {
            addEventListener: (type: string, fn: EventListenerOrEventListenerObject) => {
              listeners[type]?.add(fn);
            },
            removeEventListener: (type: string, fn: EventListenerOrEventListenerObject) => {
              listeners[type]?.delete(fn);
            },
          } as unknown as Pick<Window, "addEventListener" | "removeEventListener">;

          const seenHeights: number[] = [];
          let committed = false;
          const detach = attachConsoleDragListeners(
            fakeWindow,
            startY,
            startH,
            (h) => seenHeights.push(h),
            () => {
              committed = true;
            },
          );
          expect(listeners.mousemove.size).toBe(1);
          expect(listeners.mouseup.size).toBe(1);

          for (const y of moveYs) {
            for (const fn of [...listeners.mousemove]) {
              (fn as (ev: MouseEvent) => void)({ clientY: y } as MouseEvent);
            }
          }
          for (const h of seenHeights) {
            expect(h).toBeGreaterThanOrEqual(160);
            expect(h).toBeLessThanOrEqual(520);
          }

          if (endByUnmount) {
            detach();
            expect(committed).toBe(false);
          } else {
            for (const fn of [...listeners.mouseup]) {
              (fn as (ev: MouseEvent) => void)({} as MouseEvent);
            }
            expect(committed).toBe(true);
          }
          expect(listeners.mousemove.size).toBe(0);
          expect(listeners.mouseup.size).toBe(0);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("prop_ui_enum_labels_total_chinese: all known origins, strategy kinds, and close reasons map to Chinese", () => {
    const hasCjk = (s: string) => /[一-鿿]/.test(s);
    const knownReasons = [
      "signal_close",
      "reversion",
      "mean_reversion",
      "mean_revert",
      "orphan_flatten",
      "manual",
      "manual_strategy_close",
    ];
    const knownKinds = ["spread"];
    fc.assert(
      fc.property(
        fc.constantFrom("manual", "external", "strategy:abcdef123456"),
        fc.constantFrom(...knownReasons),
        fc.constantFrom(...knownKinds),
        (origin, reason, kind) => {
          expect(hasCjk(originLabel(origin))).toBe(true);
          expect(hasCjk(REASON_LABEL[reason] ?? "")).toBe(true);
          expect(hasCjk(KIND_LABEL[kind] ?? "")).toBe(true);
        },
      ),
      { numRuns: 100 },
    );

    const themeSwitcherSrc: string = readFileSync(
      new URL("../src/components/ThemeSwitcher.tsx", import.meta.url),
      "utf-8",
    );
    const accountStoreSrc: string = readFileSync(
      new URL("../src/store/useAccountStore.ts", import.meta.url),
      "utf-8",
    );
    expect(themeSwitcherSrc).not.toContain("Obsidian Graphite");
    expect(themeSwitcherSrc).not.toContain("Refined Xuan Paper");
    expect(accountStoreSrc).toContain('pushConsoleLog("error", "账户"');
  });

  it("prop_theme_tokens_contrast_bounds: both themes pass WCAG AA (>=4.5:1) and dark text-1 stays anti-glare [9.0, 13.0]", () => {
    const css: string = readFileSync(new URL("../src/styles/tokens.css", import.meta.url), "utf-8");
    const parseBlock = (selector: string): Record<string, [number, number, number]> => {
      const idx = css.indexOf(selector);
      expect(idx).toBeGreaterThan(-1);
      const start = css.indexOf("{", idx);
      const end = css.indexOf("}", start);
      const body = css.slice(start + 1, end);
      const map: Record<string, [number, number, number]> = {};
      for (const m of body.matchAll(/(--ds-[a-z0-9-]+)\s*:\s*(\d+)\s+(\d+)\s+(\d+)\s*;/g)) {
        map[m[1]] = [Number(m[2]), Number(m[3]), Number(m[4])];
      }
      return map;
    };
    const relLum = ([r, g, b]: [number, number, number]) => {
      const toLin = (c: number) => {
        const s = c / 255;
        return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
      };
      return 0.2126 * toLin(r) + 0.7152 * toLin(g) + 0.0722 * toLin(b);
    };
    const contrast = (a: [number, number, number], b: [number, number, number]) => {
      const l1 = Math.max(relLum(a), relLum(b));
      const l2 = Math.min(relLum(a), relLum(b));
      return (l1 + 0.05) / (l2 + 0.05);
    };

    const dark = parseBlock(':root[data-theme="dark"]');
    const warm = parseBlock(':root[data-theme="warm"]');

    fc.assert(
      fc.property(
        fc.constantFrom("dark", "warm"),
        fc.constantFrom("--ds-text-1", "--ds-text-2", "--ds-text-3"),
        fc.constantFrom("--ds-bg", "--ds-panel", "--ds-panel-2"),
        (themeName, textKey, surfaceKey) => {
          const palette = themeName === "dark" ? dark : warm;
          const ratio = contrast(palette[textKey], palette[surfaceKey]);
          expect(ratio).toBeGreaterThanOrEqual(4.5);
          if (
            themeName === "dark" &&
            textKey === "--ds-text-1" &&
            (surfaceKey === "--ds-panel" || surfaceKey === "--ds-panel-2")
          ) {
            expect(ratio).toBeGreaterThanOrEqual(9.0);
            expect(ratio).toBeLessThanOrEqual(13.0);
          }
        },
      ),
      { numRuns: 50 },
    );
  });
});
