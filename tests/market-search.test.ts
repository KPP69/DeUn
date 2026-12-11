import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { streamSignature } from "../src/hooks/useMarketSearch";

describe("useMarketSearch streamSignature property tests", () => {
  it("is order-invariant and idempotent over duplicate keys", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            exchangeId: fc.constantFrom("hyperliquid", "entropy", "lighter", "ondoperps", "arcus"),
            symbol: fc.constantFrom("BTC", "ETH", "SOL", "io:NVDA", "ARB"),
          }),
          { minLength: 0, maxLength: 30 },
        ),
        (keys) => {
          const s1 = streamSignature(keys);
          const s2 = streamSignature([...keys].reverse());
          const s3 = streamSignature([...keys, ...keys]);
          expect(s1).toBe(s2);
          expect(s1).toBe(s3);
        },
      ),
    );
  });
});
