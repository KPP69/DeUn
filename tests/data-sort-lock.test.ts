import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { applyLockedOrder, computeLockedOrder } from "../src/pages/DataPage";
import { mergeBookUpdate } from "../src/store/useLiveStore";
import type { MarketInfo, OrderBook } from "../src/lib/types";

function makeMarket(exchangeId: string, symbol: string, markPx: number | null): MarketInfo {
  return {
    exchangeId,
    symbol,
    baseSymbol: symbol,
    settlementCurrency: "USD",
    maxLeverage: 20,
    tickSize: 0.1,
    stepSize: 0.01,
    minNotional: 10,
    bidPx: markPx,
    askPx: markPx,
    midPx: markPx,
    markPx,
    indexPx: markPx,
    fundingRateRaw: null,
    fundingIntervalHours: 1,
    funding1h: null,
    fundingApr: null,
    nextFundingTime: null,
    volume24hUsd: null,
    openInterestUsd: null,
    change24h: null,
    quoteAt: markPx == null ? null : 1000,
    updatedAt: 1000,
  };
}

describe("DataPage sort-lock & non-flicker property tests", () => {
  it("locked order preserves exact relative ordering under arbitrary live price mutations", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.tuple(fc.constantFrom("hl", "en", "li", "as", "ar"), fc.string({ minLength: 1, maxLength: 6 })), {
          minLength: 1,
          maxLength: 20,
          selector: ([e, s]) => `${e}:${s}`,
        }),
        fc.constantFrom("desc" as const, "asc" as const),
        fc.array(fc.double({ min: 0.01, max: 100_000, noNaN: true, noDefaultInfinity: true }), {
          minLength: 20,
          maxLength: 20,
        }),
        fc.array(fc.double({ min: 0.01, max: 100_000, noNaN: true, noDefaultInfinity: true }), {
          minLength: 20,
          maxLength: 20,
        }),
        (pairs, dir, initialPrices, mutatedPrices) => {
          const initial = pairs.map(([e, s], i) => makeMarket(e, s, initialPrices[i]));
          const { keys, allMissing } = computeLockedOrder(initial, {}, dir);
          expect(allMissing).toBe(false);

          const mutated = pairs.map(([e, s], i) => makeMarket(e, s, mutatedPrices[i]));
          const projected = applyLockedOrder(mutated, keys);
          expect(projected.map((r) => `${r.exchangeId}:${r.symbol}`)).toEqual(keys);
        },
      ),
    );
  });

  it("cold-start missing prices flag allMissing=true, then re-lock sorts by real prices", () => {
    const cold = [makeMarket("hl", "BTC", null), makeMarket("en", "BTC", null)];
    expect(computeLockedOrder(cold, {}, "desc").allMissing).toBe(true);

    const hydrated = [makeMarket("hl", "BTC", 90_000), makeMarket("en", "BTC", 90_500)];
    const { keys, allMissing } = computeLockedOrder(hydrated, {}, "desc");
    expect(allMissing).toBe(false);
    expect(keys).toEqual(["en:BTC", "hl:BTC"]);
  });

  it("mergeBookUpdate never wipes cached BBO on empty reconnect frame", () => {
    const prev: OrderBook = {
      adapterId: "hl",
      symbol: "BTC",
      bids: [[90_000, 1]],
      asks: [[90_010, 1]],
      ts: 1000,
    };
    const empty: OrderBook = {
      adapterId: "hl",
      symbol: "BTC",
      bids: [],
      asks: [],
      ts: 2000,
    };
    const merged = mergeBookUpdate(prev, empty);
    expect(merged.bids).toEqual(prev.bids);
    expect(merged.asks).toEqual(prev.asks);
    expect(merged.ts).toBe(2000);
  });
});
