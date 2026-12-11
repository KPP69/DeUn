import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { computeFloatingPosition } from "../src/components/ui/useFloatingPosition";

describe("computeFloatingPosition viewport clamping invariants (N22)", () => {
  it("always clamps top and left within [8, max(8, viewport - size - 8)]", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 200, max: 2000 }),
        fc.integer({ min: 150, max: 1400 }),
        fc.integer({ min: -50, max: 1800 }),
        fc.integer({ min: -50, max: 1200 }),
        fc.integer({ min: 40, max: 400 }),
        fc.integer({ min: 24, max: 300 }),
        fc.constantFrom("bottom-start" as const, "top" as const),
        (vw, vh, left, top, floatW, floatH, placement) => {
          const res = computeFloatingPosition({
            rect: { top, bottom: top + 32, left, width: 120 },
            floatW,
            floatH,
            vw,
            vh,
            placement,
            offset: 4,
            matchWidth: false,
          });
          const outTop = Number(res.style.top);
          const outLeft = Number(res.style.left);
          const maxTop = Math.max(8, vh - floatH - 8);
          const maxLeft = Math.max(8, vw - floatW - 8);
          expect(outTop).toBeGreaterThanOrEqual(8);
          expect(outTop).toBeLessThanOrEqual(maxTop);
          expect(outLeft).toBeGreaterThanOrEqual(8);
          expect(outLeft).toBeLessThanOrEqual(maxLeft);
        },
      ),
      { numRuns: 200 },
    );
  });
});
