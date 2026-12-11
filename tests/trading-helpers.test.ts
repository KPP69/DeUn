import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { closePrice, validateProtect, type PositionRow } from "../src/hooks/useTradingData";
import type { OrderBook } from "../src/lib/types";

describe("useTradingData pure helper property tests", () => {
  it("validateProtect enforces long (tp > mark > sl) and short (tp < mark < sl)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        (side, mark, tp, sl) => {
          const errs = validateProtect(side, mark, String(tp), String(sl));
          if (side === "long") {
            expect(errs.tp == null).toBe(tp > mark);
            expect(errs.sl == null).toBe(sl < mark);
          } else {
            expect(errs.tp == null).toBe(tp < mark);
            expect(errs.sl == null).toBe(sl > mark);
          }
        },
      ),
    );
  });

  it("closePrice gives 20 bps passive-crossing margin (long <= bestBid, short >= bestAsk)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.001, max: 100, noNaN: true, noDefaultInfinity: true }),
        (side, bid, spread) => {
          const ask = bid + spread;
          const pos: PositionRow = {
            accountId: "a1",
            adapterId: "hl",
            symbol: "BTC",
            side,
            qty: 1,
            entryPrice: bid,
            markPrice: bid,
            unrealizedPnl: 0,
            currency: "USD",
          };
          const book: OrderBook = {
            adapterId: "hl",
            symbol: "BTC",
            bids: [[bid, 10]],
            asks: [[ask, 10]],
            ts: Date.now(),
          };
          const px = closePrice(pos, book);
          expect(px).not.toBeNull();
          if (side === "long") expect(px!).toBeLessThan(bid);
          else expect(px!).toBeGreaterThan(ask);
        },
      ),
    );
  });
});
