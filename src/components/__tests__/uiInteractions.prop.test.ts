import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { computeCloseFractionQty } from "../trading/CloseConfirm";
import { matchGlobalShortcut } from "../../App";
import { attachConsoleDragListeners } from "../ConsoleDrawer";
import { hasStrategyAlert } from "../Sidebar";
import { isProxyDirty } from "../../pages/SystemPage";
import { shouldShowDataReset } from "../../pages/DataPage";

describe("UI component interaction invariants", () => {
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

  it("hasStrategyAlert flags rescuing, reconciling, paused, and lastError even when disabled", () => {
    expect(hasStrategyAlert([{ enabled: true, statusPhase: "rescuing", lastError: null }])).toBe(true);
    expect(hasStrategyAlert([{ enabled: true, statusPhase: "reconciling", lastError: null }])).toBe(true);
    expect(hasStrategyAlert([{ enabled: true, statusPhase: "paused", lastError: null }])).toBe(true);
    expect(hasStrategyAlert([{ enabled: true, statusPhase: "monitoring", lastError: "err" }])).toBe(true);
    expect(hasStrategyAlert([{ enabled: false, statusPhase: "rescuing", lastError: "err" }])).toBe(true);
    expect(hasStrategyAlert([{ enabled: false, statusPhase: "idle", lastError: null }])).toBe(false);
    expect(hasStrategyAlert([{ enabled: true, statusPhase: "monitoring", lastError: null }])).toBe(false);
  });

  it("prop_is_proxy_dirty_trims_and_handles_nullish: unchanged or whitespace-only diff is clean", () => {
    fc.assert(
      fc.property(
        fc.string({ maxLength: 40 }),
        fc.option(fc.string({ maxLength: 40 }), { nil: undefined }),
        (input, configured) => {
          const dirty = isProxyDirty(input, configured);
          expect(dirty).toBe(input.trim() !== (configured ?? "").trim());
          expect(isProxyDirty(input, input)).toBe(false);
          expect(isProxyDirty(`  ${input}  `, input)).toBe(false);
        },
      ),
      { numRuns: 200 },
    );
  });

  it("prop_data_reset_visibility_on_demand: Reset renders iff query, submittedQuery, or searched is active", () => {
    fc.assert(
      fc.property(
        fc.string({ maxLength: 20 }),
        fc.string({ maxLength: 20 }),
        fc.boolean(),
        (query, submittedQuery, searched) => {
          const visible = shouldShowDataReset(query, submittedQuery, searched);
          const expected = query.trim().length > 0 || submittedQuery.length > 0 || searched;
          expect(visible).toBe(expected);
        },
      ),
      { numRuns: 200 },
    );
    expect(shouldShowDataReset("   ", "", false)).toBe(false);
    expect(shouldShowDataReset("BTC", "", false)).toBe(true);
    expect(shouldShowDataReset("", "ETH", false)).toBe(true);
    expect(shouldShowDataReset("", "", true)).toBe(true);
  });
});
