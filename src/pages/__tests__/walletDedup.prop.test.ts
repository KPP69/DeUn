import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { summarizeAccounts } from "../AccountPage";
import type { AccountView } from "../../lib/types";

function makeAccount(id: string, exchangeId: string): AccountView {
  return {
    id,
    label: id,
    exchangeId,
    maskedIdentifier: "0x1234…abcd",
    createdAt: 1,
    updatedAt: 1,
    status: "active",
    credentialConfigured: true,
    makerFeePct: 0,
    takerFeePct: 0,
  };
}

describe("AccountPage walletKey deduplication property tests", () => {
  it("is strictly permutation-invariant over account ordering and preserves non-null availableUsd", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.string({ minLength: 1, maxLength: 8 }), { minLength: 1, maxLength: 12 }),
        fc.array(
          fc.record({
            equityUsd: fc.double({ min: 0, max: 1e6, noNaN: true, noDefaultInfinity: true }),
            availableUsd: fc.option(fc.double({ min: 0, max: 1e6, noNaN: true, noDefaultInfinity: true }), { nil: null }),
            pnlUsd: fc.option(fc.double({ min: -1e5, max: 1e5, noNaN: true, noDefaultInfinity: true }), { nil: null }),
            walletKey: fc.option(fc.constantFrom("w1", "w2", "w3"), { nil: null }),
          }),
          { minLength: 12, maxLength: 12 },
        ),
        (ids, liveSpecs) => {
          const accounts = ids.map((id, i) => makeAccount(id, i % 2 === 0 ? "hyperliquid" : "entropy"));
          const live: Record<string, (typeof liveSpecs)[number]> = {};
          ids.forEach((id, i) => {
            live[id] = liveSpecs[i];
          });

          const forward = summarizeAccounts(accounts, live);
          const reversed = summarizeAccounts([...accounts].reverse(), live);

          expect(forward.count).toBe(reversed.count);
          expect(forward.equity).toBeCloseTo(reversed.equity, 6);
          expect(forward.availableKnown).toBe(reversed.availableKnown);
          expect(forward.available).toBeCloseTo(reversed.available, 6);
          expect(forward.pnl).toBeCloseTo(reversed.pnl, 6);
        },
      ),
    );
  });

  it("never collides distinct accounts with identical maskedIdentifier when walletKey is absent", () => {
    const a1 = makeAccount("acc-1", "hyperliquid");
    const a2 = makeAccount("acc-2", "entropy");
    const res = summarizeAccounts([a1, a2], {
      "acc-1": { equityUsd: 1000, availableUsd: 500, pnlUsd: 10, walletKey: null },
      "acc-2": { equityUsd: 2000, availableUsd: 800, pnlUsd: -5, walletKey: null },
    });
    expect(res.count).toBe(2);
    expect(res.equity).toBe(3000);
    expect(res.available).toBe(1300);
  });

  it("merges non-null availableUsd across shared walletKey regardless of order", () => {
    const a1 = makeAccount("acc-1", "hyperliquid");
    const a2 = makeAccount("acc-2", "entropy");
    const live = {
      "acc-1": { equityUsd: 1000, availableUsd: null, pnlUsd: null, walletKey: "0xabc" },
      "acc-2": { equityUsd: 1000, availableUsd: 420, pnlUsd: 15, walletKey: "0xabc" },
    };
    const r1 = summarizeAccounts([a1, a2], live);
    const r2 = summarizeAccounts([a2, a1], live);
    expect(r1).toEqual(r2);
    expect(r1.count).toBe(1);
    expect(r1.availableKnown).toBe(true);
    expect(r1.available).toBe(420);
  });

  it("tracks degradedCount per deduplicated group regardless of account order", () => {
    const a1 = makeAccount("acc-1", "hyperliquid");
    const a2 = makeAccount("acc-2", "entropy");
    const a3 = makeAccount("acc-3", "lighter");
    const live = {
      "acc-1": { status: "connected", degraded: false, equityUsd: 1000, availableUsd: 500, pnlUsd: 0, walletKey: "0xabc" },
      "acc-2": { status: "connected", degraded: true, equityUsd: 1000, availableUsd: 500, pnlUsd: 0, walletKey: "0xabc" },
      "acc-3": { status: "connected", degraded: false, equityUsd: 500, availableUsd: 200, pnlUsd: 0, walletKey: null },
    };
    const r1 = summarizeAccounts([a1, a2, a3], live);
    const r2 = summarizeAccounts([a3, a2, a1], live);
    expect(r1).toEqual(r2);
    expect(r1.count).toBe(2);
    expect(r1.degradedCount).toBe(1);
  });
});
