import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { displaySymbol, splitSymbol } from "../src/lib/symbol";
import { fmtBps, fmtPct, fmtPrice, fmtQty, fmtTimeSmart, fmtUsd } from "../src/lib/format";

const BASE_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const baseArb = fc
  .array(fc.constantFrom(...BASE_CHARS.split("")), { minLength: 2, maxLength: 6 })
  .map((chars) => chars.join(""))
  .filter(
    (s) =>
      !["USDT", "USDC", "USDG", "USD1", "USD"].some((suf) => s.endsWith(suf)),
  );

const SUFFIX_ARB = fc.constantFrom(
  "",
  "-USD",
  "-USDT",
  "-USDC",
  "-USDG",
  "-USD1",
  "USDT",
  "USDC",
  "USDG",
  "USD1",
);

const VENUE_DEFAULTS: Record<string, string> = {
  hyperliquid: "USDC",
  entropy: "USDC",
  lighter: "USDC",
  lighter_robinhood: "USDG",
  arcus: "USDG",
  ondoperps: "USD",
};

describe("v5 UI symbol & formatting property invariants", () => {
  it("splitSymbol strips io: prefix and known quote suffixes cleanly", () => {
    fc.assert(
      fc.property(
        baseArb,
        fc.boolean(),
        SUFFIX_ARB,
        (base, hasIo, suffix) => {
          const wire = `${hasIo ? "io:" : ""}${base}${suffix}`;
          const parsed = splitSymbol(wire);
          expect(parsed.base).toBe(base);
          expect(parsed.base.startsWith("io:")).toBe(false);
          expect(displaySymbol(wire)).toBe(base);
        },
      ),
      { numRuns: 200 },
    );
  });

  it("explicit settlementCurrency always takes precedence over venue default and suffix", () => {
    fc.assert(
      fc.property(
        baseArb,
        SUFFIX_ARB,
        fc.constantFrom(...Object.keys(VENUE_DEFAULTS)),
        fc.constantFrom("USDC", "USDT", "USDG", "USD1"),
        (base, suffix, exchangeId, explicit) => {
          const wire = `${base}${suffix}`;
          const parsed = splitSymbol(wire, {
            exchangeId,
            settlementCurrency: ` ${explicit} `,
          });
          expect(parsed.base).toBe(base);
          expect(parsed.quote).toBe(explicit);
        },
      ),
      { numRuns: 200 },
    );
  });

  it("venue default quote applies for bare and -USD symbols when no explicit settlementCurrency is given", () => {
    fc.assert(
      fc.property(
        baseArb,
        fc.constantFrom("", "-USD"),
        fc.constantFrom(...Object.keys(VENUE_DEFAULTS)),
        (base, suffix, exchangeId) => {
          const parsed = splitSymbol(`${base}${suffix}`, { exchangeId });
          expect(parsed.base).toBe(base);
          expect(parsed.quote).toBe(VENUE_DEFAULTS[exchangeId]);
        },
      ),
      { numRuns: 150 },
    );
  });

  it("never strips a standalone quote token into an empty base", () => {
    for (const token of ["USDT", "USDC", "USDG", "USD1", "USD"]) {
      const parsed = splitSymbol(token);
      expect(parsed.base.length).toBeGreaterThan(0);
    }
  });

  it("formatters never emit NaN, Infinity, or undefined on edge inputs", () => {
    const edgeNum = fc.oneof(
      fc.double({ min: -1e9, max: 1e9, noDefaultInfinity: false }),
      fc.constant(Number.NaN),
      fc.constant(Number.POSITIVE_INFINITY),
      fc.constant(Number.NEGATIVE_INFINITY),
      fc.constant(null as unknown as number),
      fc.constant(undefined as unknown as number),
    );

    fc.assert(
      fc.property(edgeNum, (n) => {
        const outputs = [
          fmtPrice(n),
          fmtQty(n),
          fmtUsd(n, false),
          fmtUsd(n, true),
          fmtPct(n),
          fmtBps(n),
          fmtTimeSmart(n),
        ];
        for (const out of outputs) {
          expect(typeof out).toBe("string");
          expect(out).not.toContain("NaN");
          expect(out).not.toContain("Infinity");
          expect(out).not.toContain("undefined");
        }
      }),
      { numRuns: 200 },
    );
  });

  it("fmtUsd(signed=true) preserves sign for non-trivial positive and negative amounts", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 0.01, max: 1e7, noNaN: true, noDefaultInfinity: true }),
        (pos) => {
          expect(fmtUsd(pos, true).startsWith("+")).toBe(true);
          expect(fmtUsd(-pos, true).startsWith("-")).toBe(true);
        },
      ),
      { numRuns: 150 },
    );
  });
});
