import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { displaySymbol, splitSymbol } from "../symbol";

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
  lighter: "USDC",
  lighter_robinhood: "USDG",
  entropy: "USDC",
  arcus: "USDG",
  arch: "aUSD",
  popdex: "USDT",
};

describe("symbol.ts property invariants", () => {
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

  it("strips arbitrary <venue>: prefixes cleanly", () => {
    expect(splitSymbol("xyz:NVDA-USD")).toEqual({ base: "NVDA", quote: "USD" });
    expect(splitSymbol("io:TSLA")).toEqual({ base: "TSLA", quote: null });
  });

  it("normalizes lowercase symbols and -PERP suffixes case-insensitively", () => {
    expect(splitSymbol("btcusdt")).toEqual({ base: "BTC", quote: "USDT" });
    expect(displaySymbol("btcusdt")).toBe("BTC");
    expect(splitSymbol("BTC-PERP")).toEqual({ base: "BTC", quote: null });
    expect(displaySymbol("BTC-PERP")).toBe("BTC");
    expect(displaySymbol("io:eth-perp")).toBe("ETH");
    expect(splitSymbol("btc-perp", { exchangeId: "hyperliquid" })).toEqual({
      base: "BTC",
      quote: "USDC",
    });
  });

  it("resolves Arch -PERP symbols to aUSD quote currency", () => {
    expect(splitSymbol("BTC-PERP", { exchangeId: "arch" })).toEqual({
      base: "BTC",
      quote: "aUSD",
    });
    expect(
      splitSymbol("ETH-PERP", { exchangeId: "arch", settlementCurrency: "aUSD" }),
    ).toEqual({
      base: "ETH",
      quote: "aUSD",
    });
  });
});
