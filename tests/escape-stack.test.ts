import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { pushEscape, triggerTopEscape, escapeStackSize } from "../src/lib/escapeStack";

describe("escapeStack LIFO invariants (N19)", () => {
  it("always closes strictly the topmost overlay and restores empty stack", () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 12 }), (n) => {
        const closed: number[] = [];
        const pops: Array<() => void> = [];
        for (let i = 0; i < n; i++) {
          const idx = i;
          const pop = pushEscape(() => {
            closed.push(idx);
            pop();
          });
          pops.push(pop);
        }
        expect(escapeStackSize()).toBe(n);
        for (let i = n - 1; i >= 0; i--) {
          expect(triggerTopEscape()).toBe(true);
          expect(closed[closed.length - 1]).toBe(i);
        }
        expect(escapeStackSize()).toBe(0);
        expect(triggerTopEscape()).toBe(false);
      }),
      { numRuns: 50 },
    );
  });
});
