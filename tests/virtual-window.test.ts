import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { computeWindow } from "../src/lib/virtualWindow";

describe("virtualWindow.ts property tests", () => {
  it("preserves index bounds and exact height conservation", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 16, max: 160 }), { minLength: 0, maxLength: 600 }),
        fc.integer({ min: 0, max: 40_000 }),
        fc.integer({ min: 100, max: 1200 }),
        fc.integer({ min: 0, max: 15 }),
        (heights, scrollTop, viewportHeight, overscan) => {
          const count = heights.length;
          const res = computeWindow(count, (i) => heights[i], scrollTop, viewportHeight, overscan);
          expect(res.start).toBeGreaterThanOrEqual(0);
          expect(res.end).toBeGreaterThanOrEqual(res.start);
          expect(res.end).toBeLessThanOrEqual(count);
          expect(res.offsetBefore).toBeGreaterThanOrEqual(0);
          expect(res.offsetAfter).toBeGreaterThanOrEqual(0);
          let visibleHeight = 0;
          for (let i = res.start; i < res.end; i++) visibleHeight += heights[i];
          expect(res.offsetBefore + visibleHeight + res.offsetAfter).toBe(res.totalHeight);
        },
      ),
    );
  });
});
