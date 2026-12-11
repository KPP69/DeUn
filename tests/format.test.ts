import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { fmtBps, fmtClock, fmtPct, fmtPrice, fmtUsdCompact, fmtQty, fmtUsd } from "../src/lib/format";

describe("format.ts property tests", () => {
  it("fmtPrice never outputs NaN, Infinity, -0, or scientific notation", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ noNaN: false, noDefaultInfinity: false }),
          fc.constantFrom(NaN, Infinity, -Infinity, -0, 0, 1e-8, 1e-9, 1e-12, 0.000123, 1e21, 1e25),
        ),
        (n) => {
          const s = fmtPrice(n);
          expect(s).not.toContain("NaN");
          expect(s).not.toContain("Infinity");
          expect(s).not.toBe("-0");
          expect(s).not.toMatch(/[eE][+-]?\d+/);
        },
      ),
    );
  });

  it("fmtPrice and fmtQty never round non-zero values >= 1e-8 to '0'", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 1e-8, max: 1e12, noNaN: true, noDefaultInfinity: true }),
        (n) => {
          expect(fmtPrice(n)).not.toBe("0");
          expect(fmtQty(n)).not.toBe("0");
        },
      ),
    );
  });

  it("fmtUsd never outputs '-$0.00' or '+$0.00'", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -1e9, max: 1e9, noNaN: true, noDefaultInfinity: true }),
          fc.constantFrom(-0.0049, -0.001, -0, 0, 0.001, 0.0049, NaN, Infinity, -Infinity),
        ),
        fc.boolean(),
        (n, signed) => {
          const s = fmtUsd(n, signed);
          expect(s).not.toBe("-$0.00");
          expect(s).not.toBe("+$0.00");
          expect(s).not.toContain("NaN");
        },
      ),
    );
  });

  it("fmtPct / fmtBps / fmtClock handle non-finite inputs safely", () => {
    for (const bad of [null, undefined, NaN, Infinity, -Infinity]) {
      expect(fmtPct(bad)).toBe("—");
      expect(fmtBps(bad)).toBe("—");
      expect(fmtClock(bad)).toBe("—");
    }
    expect(fmtPct(-0)).toBe("+0%");
    expect(fmtBps(-0)).toBe("0 bps");
  });
});

describe("format N23 invariants (fmtUsdCompact negative sign & fmtPrice non-zero floor)", () => {
  it("places minus sign before $ in fmtUsdCompact and never emits -$0", () => {
    expect(fmtUsdCompact(-1_500_000)).toBe("-$1.50M");
    expect(fmtUsdCompact(-0.01)).toBe("$0");
    fc.assert(
      fc.property(fc.double({ min: -1e12, max: 1e12, noNaN: true }), (v) => {
        const s = fmtUsdCompact(v);
        expect(s.startsWith("$-")).toBe(false);
        expect(s).not.toBe("-$0");
      }),
      { numRuns: 100 },
    );
  });

  it("never rounds non-zero prices >= 1e-8 to '0' even with a coarse tick", () => {
    expect(fmtPrice(0.004, 0.01)).not.toBe("0");
    fc.assert(
      fc.property(
        fc.double({ min: 1e-8, max: 1, noNaN: true }),
        fc.constantFrom(0.01, 0.1, 1),
        (px, tick) => {
          expect(fmtPrice(px, tick)).not.toBe("0");
        },
      ),
      { numRuns: 100 },
    );
  });
});
