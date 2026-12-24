import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { isCancelConfirmed, isProtectOrderAccepted, matchLivePosition, nonAtomicTpslEntries, parseQty, selectReplaceableProtectionOrders } from "../trading/ProtectionModal";
import { classifyCloseOutcome } from "../trading/CloseConfirm";
import { fmtFixed, fmtNum1, fmtSig } from "../../lib/format";
import {
  bookFresh,
  protectionFor,
  tpslLabel,
  type PositionRow,
} from "../../hooks/useTradingData";
import {
  buildAccountPayload,
  routeAccountFieldInput,
  validateField,
} from "../AccountModal";
import { useAccountUiStore } from "../../store/useAccountUiStore";
import type { OrderBook, OrderInfo, VenueSchemaField } from "../../lib/types";

function mkOrder(overrides: Partial<OrderInfo> = {}): OrderInfo {
  return {
    orderId: "ord-1",
    clientOrderId: "cid-1",
    exchangeId: "hyperliquid",
    accountId: "acc-1",
    symbol: "BTC",
    side: "sell",
    orderType: "trigger",
    status: "open",
    price: 100,
    quantity: 1,
    filledQuantity: 0,
    remainingQuantity: 1,
    averageFillPrice: null,
    error: null,
    triggerPx: 110,
    tpsl: null,
    reduceOnly: false,
    isPositionTpsl: false,
    origin: "manual",
    createdAt: 1,
    updatedAt: 1,
    ...overrides,
  };
}

function mkPosition(overrides: Partial<PositionRow> = {}): PositionRow {
  return {
    accountId: "acc-1",
    adapterId: "hyperliquid",
    symbol: "BTC",
    side: "long",
    qty: 2,
    entryPrice: 100,
    markPrice: 100,
    unrealizedPnl: 0,
    currency: "USD",
    ...overrides,
  };
}

describe("ProtectionModal & useTradingData pure helper property tests", () => {
  it("parseQty defaults to maxQty on empty/whitespace, accepts (0, maxQty], and rejects <=0, >maxQty, or non-finite", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 0.0001, max: 10_000, noNaN: true, noDefaultInfinity: true }),
        fc.oneof(
          fc.constant(""),
          fc.constant("   "),
          fc.double({ min: -100, max: 0, noNaN: true, noDefaultInfinity: true }).map(String),
          fc.double({ min: 0.0001, max: 20_000, noNaN: true, noDefaultInfinity: true }).map(String),
          fc.constantFrom("abc", "NaN", "Infinity", "-Infinity"),
        ),
        (maxQty, raw) => {
          const res = parseQty(raw, maxQty);
          if (raw.trim() === "") {
            expect(res.err).toBeUndefined();
            expect(res.val).toBe(maxQty);
            return;
          }
          const n = Number(raw);
          if (!Number.isFinite(n) || n <= 0 || n > maxQty) {
            expect(res.err).toBeTruthy();
            expect(res.val).toBe(maxQty);
          } else {
            expect(res.err).toBeUndefined();
            expect(res.val).toBe(n);
          }
        },
      ),
      { numRuns: 150 },
    );
  });

  it("tpslLabel honors explicit tpsl, returns null without triggerPx, and derives tp/sl from markPrice otherwise", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.option(fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }), { nil: null }),
        fc.constantFrom<string | null>(null, "tp", "sl", "other"),
        (side, markPrice, triggerPx, tpsl) => {
          const order = mkOrder({ triggerPx, tpsl });
          const label = tpslLabel(order, { side, markPrice });
          if (tpsl === "tp" || tpsl === "sl") {
            expect(label).toBe(tpsl);
          } else if (triggerPx == null) {
            expect(label).toBeNull();
          } else {
            const above = triggerPx > markPrice;
            const expected = side === "long" ? (above ? "tp" : "sl") : above ? "sl" : "tp";
            expect(label).toBe(expected);
          }
        },
      ),
      { numRuns: 150 },
    );
  });

  it("protectionFor filters strictly by (accountId, symbol, triggerPx != null) and tallies tp/sl counts accurately", () => {
    const orderArb = fc.record({
      accountId: fc.constantFrom("acc-1", "acc-2"),
      symbol: fc.constantFrom("BTC", "ETH"),
      side: fc.constantFrom("buy", "sell"),
      triggerPx: fc.option(fc.double({ min: 1, max: 200, noNaN: true, noDefaultInfinity: true }), { nil: null }),
      tpsl: fc.constantFrom<string | null>(null, "tp", "sl"),
    });

    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 10, max: 150, noNaN: true, noDefaultInfinity: true }),
        fc.array(orderArb, { maxLength: 20 }),
        (side, markPrice, specs) => {
          const pos = mkPosition({ side, markPrice });
          const expectedCloseSide = side === "long" ? "sell" : "buy";
          const open = specs.map((s, idx) =>
            mkOrder({
              orderId: `ord-${idx}`,
              clientOrderId: `cid-${idx}`,
              accountId: s.accountId,
              symbol: s.symbol,
              side: s.side,
              triggerPx: s.triggerPx,
              tpsl: s.tpsl,
            }),
          );
          const prot = protectionFor("acc-1", "BTC", open, pos);
          for (const o of prot.orders) {
            expect(o.accountId).toBe("acc-1");
            expect(o.symbol).toBe("BTC");
            expect(o.side).toBe(expectedCloseSide);
            expect(o.triggerPx).not.toBeNull();
          }
          expect(prot.tpCount + prot.slCount).toBe(prot.orders.length);
          expect(prot.tp != null).toBe(prot.tpCount > 0);
          expect(prot.sl != null).toBe(prot.slCount > 0);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("protectionFor keeps unresolved and pending trigger orders in orders without counting them as active protection", () => {
    const pos = mkPosition({ side: "long", markPrice: 100 });
    const unresolvedTp = mkOrder({
      orderId: "ord-u-tp",
      clientOrderId: "cid-u-tp",
      accountId: "acc-1",
      symbol: "BTC",
      triggerPx: 120,
      tpsl: "tp",
      status: "unresolved",
    });
    const pendingSl = mkOrder({
      orderId: "ord-p-sl",
      clientOrderId: "cid-p-sl",
      accountId: "acc-1",
      symbol: "BTC",
      triggerPx: 80,
      tpsl: "sl",
      status: "pending",
    });
    const protOnlyUnconfirmed = protectionFor("acc-1", "BTC", [unresolvedTp, pendingSl], pos);
    expect(protOnlyUnconfirmed.orders).toHaveLength(2);
    expect(protOnlyUnconfirmed.tp).toBeNull();
    expect(protOnlyUnconfirmed.sl).toBeNull();
    expect(protOnlyUnconfirmed.tpCount).toBe(0);
    expect(protOnlyUnconfirmed.slCount).toBe(0);

    const activeSl = mkOrder({
      orderId: "ord-a-sl",
      clientOrderId: "cid-a-sl",
      accountId: "acc-1",
      symbol: "BTC",
      triggerPx: 85,
      tpsl: "sl",
      status: "open",
    });
    const protMixed = protectionFor("acc-1", "BTC", [unresolvedTp, pendingSl, activeSl], pos);
    expect(protMixed.orders).toHaveLength(3);
    expect(protMixed.tp).toBeNull();
    expect(protMixed.tpCount).toBe(0);
    expect(protMixed.sl).toBe(85);
    expect(protMixed.slCount).toBe(1);
  });

  it("bookFresh returns true iff book is defined and age <= 10_000 ms", () => {
    expect(bookFresh(undefined, 1_000_000)).toBe(false);
    fc.assert(
      fc.property(
        fc.integer({ min: 100_000, max: 10_000_000 }),
        fc.integer({ min: -5_000, max: 30_000 }),
        (now, ageMs) => {
          const book: OrderBook = {
            adapterId: "hyperliquid",
            symbol: "BTC",
            bids: [[100, 1]],
            asks: [[101, 1]],
            ts: now - ageMs,
          };
          expect(bookFresh(book, now)).toBe(ageMs <= 10_000);
        },
      ),
      { numRuns: 150 },
    );
  });
});

describe("AccountModal pure helpers & secret isolation property tests", () => {
  const sampleFields: VenueSchemaField[] = [
    { key: "apiKey", label: "API Key", kind: "text", required: true, min: null, max: null, forbidden: [], hint: null },
    { key: "apiSecret", label: "API Secret", kind: "password", required: true, min: null, max: null, forbidden: [], hint: null },
    { key: "accountIndex", label: "账户索引", kind: "number", required: true, min: 0, max: 255, forbidden: [1, 2], hint: null },
  ];

  it("validateField enforces required, integer, min/max, and forbidden bounds", () => {
    const numField = sampleFields[2];
    fc.assert(
      fc.property(
        fc.oneof(
          fc.constant(""),
          fc.constant("  "),
          fc.integer({ min: -20, max: 300 }).map(String),
          fc.double({ min: 0.1, max: 254.9, noNaN: true, noDefaultInfinity: true })
            .filter((n) => !Number.isInteger(n))
            .map(String),
          fc.constantFrom("abc", "NaN", "Infinity"),
        ),
        (raw) => {
          const err = validateField(numField, raw);
          const trimmed = raw.trim();
          const n = Number(trimmed);
          const valid =
            trimmed !== "" &&
            Number.isFinite(n) &&
            Number.isInteger(n) &&
            n >= 0 &&
            n <= 255 &&
            n !== 1 &&
            n !== 2;
          expect(err === null).toBe(valid);
        },
      ),
      { numRuns: 150 },
    );

    const optNum: VenueSchemaField = { ...numField, required: false };
    expect(validateField(optNum, "")).toBeNull();
    expect(validateField(optNum, "   ")).toBeNull();
  });

  it("buildAccountPayload enforces edit-mode all-or-nothing credentials and fee bounds [0, 10]", () => {
    fc.assert(
      fc.property(
        fc.boolean(),
        fc.constantFrom("Main", "  Desk-1  "),
        fc.double({ min: 0, max: 10, noNaN: true, noDefaultInfinity: true }).map((n) => n.toFixed(4)),
        fc.double({ min: 0, max: 10, noNaN: true, noDefaultInfinity: true }).map((n) => n.toFixed(4)),
        fc.constantFrom("", "key-abc"),
        fc.constantFrom("", "sec-xyz"),
        fc.constantFrom("", "5"),
        (isEdit, label, makerFeePct, takerFeePct, apiKey, apiSecret, accountIndex) => {
          const map: Record<string, string> = { apiKey, apiSecret, accountIndex };
          const res = buildAccountPayload({
            isEdit,
            label,
            makerFeePct,
            takerFeePct,
            fields: sampleFields,
            getRawValue: (f) => map[f.key] ?? "",
          });
          const filledCount = [apiKey, apiSecret, accountIndex].filter((v) => v.trim() !== "").length;

          if (isEdit && filledCount === 0) {
            expect(res.ok).toBe(true);
            if (res.ok) {
              expect(res.credentials).toBeNull();
              expect(res.label).toBe(label.trim());
            }
          } else if (filledCount === sampleFields.length) {
            expect(res.ok).toBe(true);
            if (res.ok) {
              expect(res.credentials).toEqual({
                apiKey: apiKey.trim(),
                apiSecret: apiSecret.trim(),
                accountIndex: Number(accountIndex),
              });
            }
          } else {
            expect(res.ok).toBe(false);
            if (!res.ok) {
              expect(Object.keys(res.fieldErrors).length).toBeGreaterThan(0);
              if (isEdit) {
                expect(res.formError).toBe("更新凭证时请填写完整。");
              }
            }
          }
        },
      ),
      { numRuns: 150 },
    );
  });

  it("buildAccountPayload rejects out-of-range fees (< 0 or > 10)", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -100, max: -0.501, noNaN: true, noDefaultInfinity: true }),
          fc.double({ min: 10.001, max: 100, noNaN: true, noDefaultInfinity: true }),
        ),
        (badFee) => {
          const res = buildAccountPayload({
            isEdit: true,
            label: "Acc",
            makerFeePct: String(badFee),
            takerFeePct: "0.02",
            fields: sampleFields,
            getRawValue: () => "",
          });
          expect(res.ok).toBe(false);
          if (!res.ok) expect(res.fieldErrors.makerFeePct).toBeTruthy();
        },
      ),
      { numRuns: 50 },
    );
  });

  it("password fields are routed strictly to local state and never stored in useAccountUiStore", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            field: fc.constantFrom(...sampleFields),
            value: fc.string({ minLength: 1, maxLength: 32 }),
          }),
          { minLength: 1, maxLength: 20 },
        ),
        (edits) => {
          useAccountUiStore.getState().openAdd();
          const localSecrets: Record<string, string> = {};
          for (const { field, value } of edits) {
            routeAccountFieldInput(
              field,
              value,
              (k, v) => {
                localSecrets[k] = v;
              },
              useAccountUiStore.getState().setFieldValue,
            );
          }
          const storeValues = useAccountUiStore.getState().values;
          expect(storeValues.apiSecret).toBeUndefined();
          for (const f of sampleFields) {
            if (f.kind === "password") {
              expect(storeValues[f.key]).toBeUndefined();
            }
          }
          const lastSecret = [...edits].reverse().find((e) => e.field.kind === "password");
          if (lastSecret) {
            expect(localSecrets[lastSecret.field.key]).toBe(lastSecret.value);
          }
          useAccountUiStore.getState().close();
          expect(useAccountUiStore.getState().values).toEqual({});
        },
      ),
      { numRuns: 100 },
    );
  });

  it("selectReplaceableProtectionOrders selects manual/external triggers and skips protect:* into skippedProtected", () => {
    const orders: OrderInfo[] = [
      mkOrder({ orderId: "m1", origin: "manual", triggerPx: 110, reduceOnly: true }),
      mkOrder({ orderId: "e1", origin: "external", symbol: "btc", triggerPx: 90, tpsl: "sl" }),
      mkOrder({ orderId: "p1", origin: "protect:strat123", triggerPx: 85, reduceOnly: true }),
      mkOrder({ orderId: "s1", origin: "strategy:strat123", triggerPx: 120, isPositionTpsl: true }),
      mkOrder({ orderId: "entry-stop", origin: "manual", triggerPx: 115, reduceOnly: false, tpsl: null }),
      mkOrder({ orderId: "no-trig", origin: "manual", triggerPx: null, reduceOnly: true }),
      mkOrder({ orderId: "other-sym", origin: "manual", symbol: "ETH", triggerPx: 3000, reduceOnly: true }),
      mkOrder({ orderId: "other-acc", origin: "external", accountId: "acc-2", triggerPx: 110, reduceOnly: true }),
    ];
    const { replaceable, skippedProtected } = selectReplaceableProtectionOrders("acc-1", "BTC", orders);
    expect(replaceable.map((o) => o.orderId)).toEqual(["m1", "e1"]);
    expect(skippedProtected.map((o) => o.orderId)).toEqual(["p1", "s1"]);

    // Hedge-mode side filtering isolates long (sell-to-close) vs short (buy-to-close) triggers.
    const hedgeOrders: OrderInfo[] = [
      mkOrder({ orderId: "long-sl", side: "sell", origin: "manual", triggerPx: 90, tpsl: "sl" }),
      mkOrder({ orderId: "short-sl", side: "buy", origin: "manual", triggerPx: 110, tpsl: "sl" }),
    ];
    expect(
      selectReplaceableProtectionOrders("acc-1", "BTC", hedgeOrders, "long").replaceable.map((o) => o.orderId),
    ).toEqual(["long-sl"]);
    expect(
      selectReplaceableProtectionOrders("acc-1", "BTC", hedgeOrders, "short").replaceable.map((o) => o.orderId),
    ).toEqual(["short-sl"]);
  });

  it("isCancelConfirmed returns true iff error is absent and status is canceled/filled/expired", () => {
    expect(isCancelConfirmed({ error: null, status: "canceled" })).toBe(true);
    expect(isCancelConfirmed({ error: null, status: "filled" })).toBe(true);
    expect(isCancelConfirmed({ error: null, status: "expired" })).toBe(true);
    expect(isCancelConfirmed({ error: "boom", status: "canceled" })).toBe(false);
    expect(isCancelConfirmed({ error: null, status: "open" })).toBe(false);
    expect(isCancelConfirmed({ error: null, status: "unresolved" })).toBe(false);
    expect(isCancelConfirmed({ error: null, status: "rejected" })).toBe(false);
    expect(isCancelConfirmed({ error: null, status: "failed" })).toBe(false);
  });

  it("classifyCloseOutcome distinguishes error, 0-fill/partial-fill warn, and full-fill ok", () => {
    expect(
      classifyCloseOutcome({ error: "bad", status: "filled", filledQuantity: 1, quantity: 1 }, 1).kind,
    ).toBe("error");
    for (const st of ["unresolved", "rejected", "failed"] as const) {
      expect(
        classifyCloseOutcome({ error: null, status: st, filledQuantity: 0, quantity: 1 }, 1).kind,
      ).toBe("error");
    }
    expect(
      classifyCloseOutcome({ error: null, status: "canceled", filledQuantity: 0, quantity: 1 }, 1).kind,
    ).toBe("warn");
    expect(
      classifyCloseOutcome({ error: null, status: "canceled", filledQuantity: 0.4, quantity: 1 }, 1).kind,
    ).toBe("warn");
    expect(
      classifyCloseOutcome({ error: null, status: "filled", filledQuantity: 1, quantity: 1 }, 1).kind,
    ).toBe("ok");
  });

  it("lib/format fmtFixed / fmtNum1 / fmtSig never throw on null, NaN, or Infinity", () => {
    for (const bad of [null, undefined, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(fmtFixed(bad, 2, "%")).toBe("—");
      expect(fmtNum1(bad)).toBe("—");
      expect(fmtSig(bad, 4)).toBe("—");
    }
    expect(fmtFixed(12.345, 2, "%")).toBe("12.35%");
    expect(fmtNum1(12.34)).toBe("12.3");
    expect(fmtSig(0.012345, 4)).toBe("0.01235");
  });
});

describe("Wave 16: modal position-side matching & SL-first ordering", () => {
  it("matchLivePosition returns undefined when position flips side on the same symbol", () => {
    const flipped = [mkPosition({ symbol: "BTC", side: "short", qty: 3 })];
    expect(matchLivePosition(flipped, { symbol: "btc", side: "long" })).toBeUndefined();
    expect(matchLivePosition(flipped, { symbol: "btc", side: "short" })?.qty).toBe(3);
  });

  it("nonAtomicTpslEntries places SL before TP", () => {
    const entries = nonAtomicTpslEntries(95, 1.5, 110, 1.5);
    expect(entries.map((e) => e[2])).toEqual(["sl", "tp"]);
    expect(entries[0]).toEqual([95, 1.5, "sl"]);
    expect(entries[1]).toEqual([110, 1.5, "tp"]);
  });

  it("isProtectOrderAccepted uses a strict positive allowlist and rejects canceled/expired/unresolved", () => {
    for (const ok of ["open", "submitted", "pending", "partially_filled", "filled"] as const) {
      expect(isProtectOrderAccepted({ error: null, status: ok })).toBe(true);
      expect(isProtectOrderAccepted({ error: "boom", status: ok })).toBe(false);
    }
    for (const bad of ["canceled", "expired", "unresolved", "rejected", "failed"] as const) {
      expect(isProtectOrderAccepted({ error: null, status: bad })).toBe(false);
    }
    expect(
      isProtectOrderAccepted({ error: null, status: "unknown" as unknown as OrderInfo["status"] }),
    ).toBe(false);
  });

  it("useAccountUiStore.openEdit preserves explicit 0% maker/taker fees", () => {
    useAccountUiStore.getState().openEdit({
      id: "acc-0",
      label: "ZeroFee",
      exchangeId: "hyperliquid",
      maskedIdentifier: "0x0",
      status: "active",
      credentialConfigured: true,
      makerFeePct: 0,
      takerFeePct: 0,
      createdAt: 1,
      updatedAt: 1,
    });
    expect(useAccountUiStore.getState().makerFeePct).toBe("0");
    expect(useAccountUiStore.getState().takerFeePct).toBe("0");
    useAccountUiStore.getState().close();
  });
});
