import { describe, expect, it } from "vitest";
import fc from "fast-check";
import {
  DEFAULT_PARAMS,
  DEFAULT_ROTATION_PARAMS,
  toNativeSymbol,
  type StrategyFormValues,
  type VenueSchema,
} from "../types";
import { validateSpreadForm } from "../../components/strategy/spread/validate";
import { validateRotationForm, ROTATION_NUMERIC_KEYS } from "../../components/strategy/rotation/validate";
import { useStrategyUiStore } from "../../store/useStrategyUiStore";

function mkForm(overrides: Partial<StrategyFormValues> = {}): StrategyFormValues {
  const baseParams: Record<string, string> = {};
  for (const [k, v] of Object.entries(DEFAULT_PARAMS)) {
    baseParams[k] = String(v);
  }
  return {
    id: "s-1",
    kind: "spread",
    mode: "auto",
    legA: { exchangeId: "arcus", accountId: "acc-a", symbol: "" },
    legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: "" },
    params: baseParams as StrategyFormValues["params"],
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

describe("Strategy form real validation property tests", () => {
  it("validateSpreadForm enforces autoPoolSize integer bounds [0, 200] in auto mode (rejecting floats & out-of-range)", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.integer({ min: -50, max: 350 }),
          fc.double({ min: 0.1, max: 199.9, noNaN: true, noDefaultInfinity: true }).filter((n) => !Number.isInteger(n)),
        ),
        (poolSize) => {
          const base = mkForm({ mode: "auto" });
          base.params.autoPoolSize = String(poolSize);
          const res = validateSpreadForm(base, null, null, null);
          if (Number.isInteger(poolSize) && poolSize >= 0 && poolSize <= 200) {
            expect(res.ok).toBe(true);
          } else {
            expect(res.ok).toBe(false);
            if (!res.ok) expect(res.errors.autoPoolSize).toBeTruthy();
          }
        },
      ),
      { numRuns: 150 },
    );
  });

  it("validateSpreadForm zeroes leverageA, leverageB, and leg symbols in auto mode regardless of stale form values", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 100 }),
        fc.integer({ min: 1, max: 100 }),
        fc.string({ minLength: 1, maxLength: 12 }),
        (levA, levB, staleSym) => {
          const form = mkForm({
            mode: "auto",
            legA: { exchangeId: "arcus", accountId: "acc-a", symbol: staleSym },
            legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: staleSym },
          });
          form.params.leverageA = String(levA);
          form.params.leverageB = String(levB);
          const res = validateSpreadForm(form, null, null, null);
          expect(res.ok).toBe(true);
          if (res.ok) {
            expect(res.input.params.leverageA).toBe(0);
            expect(res.input.params.leverageB).toBe(0);
            expect(res.input.legA.symbol).toBe("");
            expect(res.input.legB.symbol).toBe("");
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("validateSpreadForm enforces takeFraction in (0, 1]", () => {
    fc.assert(
      fc.property(
        fc.double({ min: -5, max: 5, noNaN: true, noDefaultInfinity: true }),
        (tf) => {
          const form = mkForm({ mode: "auto" });
          form.params.takeFraction = String(tf);
          const res = validateSpreadForm(form, null, null, null);
          const valid = tf > 0 && tf <= 1;
          expect(res.ok).toBe(valid);
          if (!res.ok) expect(res.errors.takeFraction).toBeTruthy();
        },
      ),
      { numRuns: 150 },
    );
  });

  it("validateSpreadForm enforces inventoryFloorFrac in [0, 1]", () => {
    fc.assert(
      fc.property(
        fc.double({ min: -5, max: 5, noNaN: true, noDefaultInfinity: true }),
        (floorFrac) => {
          const form = mkForm({ mode: "auto" });
          form.params.inventoryFloorFrac = String(floorFrac);
          const res = validateSpreadForm(form, null, null, null);
          const valid = floorFrac >= 0 && floorFrac <= 1;
          expect(res.ok).toBe(valid);
          if (!res.ok) expect(res.errors.inventoryFloorFrac).toBeTruthy();
        },
      ),
      { numRuns: 150 },
    );
  });

  it("validateSpreadForm enforces maxConsecutiveFailures as a u32 integer [0, 0xffff_ffff]", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.integer({ min: -20, max: 100 }),
          fc.constantFrom(0xffff_ffff, 0x1_0000_0000, 5_000_000_000),
          fc.double({ min: 0.05, max: 20, noNaN: true, noDefaultInfinity: true }).filter((n) => !Number.isInteger(n)),
        ),
        (failures) => {
          const form = mkForm({ mode: "auto" });
          form.params.maxConsecutiveFailures = String(failures);
          const res = validateSpreadForm(form, null, null, null);
          const valid = Number.isInteger(failures) && failures >= 0 && failures <= 0xffff_ffff;
          expect(res.ok).toBe(valid);
          if (!res.ok) expect(res.errors.maxConsecutiveFailures).toBeTruthy();
        },
      ),
      { numRuns: 150 },
    );
  });

  it("toNativeSymbol is idempotent across prefixed and unprefixed venues", () => {
    const schemas: VenueSchema[] = [
      {
        id: "entropy",
        name: "Entropy",
        symbolPrefix: "xyz:",
        capabilities: { trading: true, triggerOrders: true, accountWs: true },
        fields: [],
      },
      {
        id: "hyperliquid",
        name: "Hyperliquid",
        capabilities: { trading: true, triggerOrders: true, accountWs: true },
        fields: [],
      },
    ];
    fc.assert(
      fc.property(
        fc.constantFrom("entropy", "hyperliquid", "unknown"),
        fc.oneof(
          fc.string({ minLength: 1, maxLength: 12 }),
          fc.string({ minLength: 1, maxLength: 12 }).map((s) => `xyz:${s}`),
        ),
        (exchangeId, sym) => {
          const once = toNativeSymbol(exchangeId, sym, schemas);
          const twice = toNativeSymbol(exchangeId, once, schemas);
          expect(twice).toBe(once);
          if (exchangeId === "entropy") {
            expect(once.startsWith("xyz:")).toBe(true);
          } else {
            expect(once).toBe(sym);
          }
        },
      ),
      { numRuns: 150 },
    );
  });

  it("validateSpreadForm ignores arbitrary invalid autoPoolSize strings in manual mode and falls back to default", () => {
    const ranked = [
      {
        baseSymbol: "NVDA",
        symbolA: "NVDA-USD",
        symbolB: "NVDA-USD.P",
        spreadBps: 1,
        maxLeverageA: 10,
        maxLeverageB: 10,
        maxLeverage: 10,
        priceA: 130,
        priceB: 130,
        volume24hUsd: 1_000_000,
      },
    ];
    fc.assert(
      fc.property(
        fc.oneof(
          fc.string({ minLength: 1, maxLength: 16 }),
          fc.integer({ min: -500, max: -1 }).map(String),
          fc.integer({ min: 201, max: 9999 }).map(String),
          fc.constantFrom("abc", "NaN", "Infinity", "12.5", "-0.1", "99999"),
        ),
        (badPoolSize) => {
          const base = mkForm({
            mode: "manual",
            legA: { exchangeId: "arcus", accountId: "acc-a", symbol: "NVDA" },
            legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: "NVDA" },
          });
          base.params.autoPoolSize = badPoolSize;
          const res = validateSpreadForm(base, ranked, null, null);
          expect(res.ok).toBe(true);
          if (res.ok) {
            expect(res.input.params.autoPoolSize).toBe(DEFAULT_PARAMS.autoPoolSize ?? 200);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("DEFAULT_PARAMS reflects updated Stage 1 defaults", () => {
    expect(DEFAULT_PARAMS.marginPerLegUsd).toBe(10);
    expect(DEFAULT_PARAMS.autoPoolSize).toBe(200);
    expect(DEFAULT_PARAMS.upperBps).toBe(10);
    expect(DEFAULT_PARAMS.lowerBps).toBe(10);
    expect(DEFAULT_PARAMS.persistSec).toBe(1);
    expect(DEFAULT_PARAMS.legSlippageBps).toBe(15);
    expect(DEFAULT_PARAMS.hedgeSlippageBps).toBe(20);
    expect(DEFAULT_PARAMS.autoMinUpperBps).toBe(4);
    expect(DEFAULT_PARAMS.autoMinLowerBps).toBe(4);
    expect(DEFAULT_PARAMS.orderSliceFrac).toBe(0.5);
    expect(DEFAULT_PARAMS.inventoryFloorFrac).toBe(0);
    expect(DEFAULT_PARAMS.inventoryScaleBps).toBe(5);
  });

  it("P0-15: validateSpreadForm rejects new manual save while ranked===null and preserves existing suffixed symbols", () => {
    const baseParams: Record<string, string> = {};
    for (const [k, v] of Object.entries(DEFAULT_PARAMS)) {
      baseParams[k] = String(v);
    }
    const form: StrategyFormValues = {
      id: "s-1",
      kind: "spread",
      mode: "manual",
      legA: { exchangeId: "arcus", accountId: "acc-a", symbol: "NVDA" },
      legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: "NVDA" },
      params: baseParams as StrategyFormValues["params"],
      enabled: false,
      recordOnly: false,
    };
    // Without existingInstance and ranked === null, must NOT strip suffixes via fallback.
    const rejected = validateSpreadForm(form, null, null, null);
    expect(rejected.ok).toBe(false);

    // With matching existingInstance and ranked === null, preserves exact wire suffixes.
    const preserved = validateSpreadForm(form, null, null, {
      legA: { exchangeId: "arcus", symbol: "NVDA-USD" },
      legB: { exchangeId: "ondoperps", symbol: "NVDA-USD.P" },
    });
    expect(preserved.ok).toBe(true);
    if (preserved.ok) {
      expect(preserved.input.legA.symbol).toBe("NVDA-USD");
      expect(preserved.input.legB.symbol).toBe("NVDA-USD.P");
    }
  });

  it("validateSpreadForm enforces orderSliceFrac in (0, 1]", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -10, max: 0, noNaN: true }),
          fc.double({ min: 1.001, max: 10, noNaN: true }),
        ),
        (badSlice) => {
          const form = mkForm();
          form.params.orderSliceFrac = String(badSlice);
          const res = validateSpreadForm(form, null, null);
          expect(res.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("validateSpreadForm rejects choosing the same accountId for legA and legB", () => {
    fc.assert(
      fc.property(fc.string({ minLength: 1, maxLength: 24 }), (sameAcc) => {
        const res = validateSpreadForm(
          mkForm({
            legA: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
            legB: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
          }),
          null,
          null,
        );
        expect(res.ok).toBe(false);
      }),
      { numRuns: 50 },
    );
  });

  it("useStrategyUiStore supports pick -> edit -> backToList and persists initialDraftSnap", () => {
    const store = useStrategyUiStore.getState();
    store.openPick();
    expect(useStrategyUiStore.getState().view).toBe("pick");
    store.openNew("hyperliquid", "entropy");
    expect(useStrategyUiStore.getState().view).toBe("edit");
    const snap0 = useStrategyUiStore.getState().initialDraftSnap;
    expect(JSON.stringify(useStrategyUiStore.getState().draft)).toBe(snap0);
    useStrategyUiStore.getState().patchDraft({ symbol: "BTC" });
    expect(useStrategyUiStore.getState().initialDraftSnap).toBe(snap0);
    expect(JSON.stringify(useStrategyUiStore.getState().draft)).not.toBe(snap0);
    useStrategyUiStore.getState().backToList();
    expect(useStrategyUiStore.getState().view).toBe("list");
  });
});

describe("validateRotationForm property invariants", () => {
  it("accepts blank numeric strings by falling back to DEFAULT_ROTATION_PARAMS", () => {
    const blankParams = Object.fromEntries(ROTATION_NUMERIC_KEYS.map((k) => [k, ""])) as Record<
      (typeof ROTATION_NUMERIC_KEYS)[number],
      string
    >;
    const res = validateRotationForm({
      id: null,
      legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
      legB: { exchangeId: "arcus", accountId: "acc-b", symbol: "" },
      params: blankParams,
      makerLegMode: "AutoLowFee",
      protectOrders: true,
      enabled: true,
      recordOnly: false,
    });
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.input.params).toEqual(DEFAULT_ROTATION_PARAMS);
    }
  });

  it("rejects out-of-range minCorridorPct and protectLiqBufferPct", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 80.1, max: 200.0, noNaN: true }),
        (badCorr) => {
          const base = Object.fromEntries(
            ROTATION_NUMERIC_KEYS.map((k) => [k, String(DEFAULT_ROTATION_PARAMS[k])]),
          ) as Record<(typeof ROTATION_NUMERIC_KEYS)[number], string>;
          const res = validateRotationForm({
            id: null,
            legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
            legB: { exchangeId: "arcus", accountId: "acc-b", symbol: "" },
            params: {
              ...base,
              minCorridorPct: String(badCorr),
            },
            makerLegMode: "AutoLowFee",
            protectOrders: true,
            enabled: true,
            recordOnly: false,
          });
          expect(res.ok).toBe(false);
          if (!res.ok) expect(res.errors.minCorridorPct).toBeTruthy();
        },
      ),
      { numRuns: 50 },
    );
  });

  it("validateRotationForm enforces minAprPct in [-1000, 100_000]", () => {
    const base = Object.fromEntries(
      ROTATION_NUMERIC_KEYS.map((k) => [k, String(DEFAULT_ROTATION_PARAMS[k])]),
    ) as Record<(typeof ROTATION_NUMERIC_KEYS)[number], string>;
    for (const [val, expectedOk] of [
      [-1000, true],
      [0, true],
      [100_000, true],
      [-1000.1, false],
      [100_000.1, false],
    ] as const) {
      const res = validateRotationForm({
        id: null,
        legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
        legB: { exchangeId: "arcus", accountId: "acc-b", symbol: "" },
        params: { ...base, minAprPct: String(val) },
        makerLegMode: "AutoLowFee",
        protectOrders: true,
        enabled: true,
        recordOnly: false,
      });
      expect(res.ok).toBe(expectedOk);
      if (!res.ok) expect(res.errors.minAprPct).toBeTruthy();
    }
  });

  it("validateRotationForm enforces makerTimeoutSec === 0 or in [1, 600]", () => {
    const base = Object.fromEntries(
      ROTATION_NUMERIC_KEYS.map((k) => [k, String(DEFAULT_ROTATION_PARAMS[k])]),
    ) as Record<(typeof ROTATION_NUMERIC_KEYS)[number], string>;
    for (const [val, expectedOk] of [
      [-1, false],
      [0, true],
      [0.5, false],
      [1, true],
      [600, true],
      [601, false],
    ] as const) {
      const res = validateRotationForm({
        id: null,
        legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
        legB: { exchangeId: "arcus", accountId: "acc-b", symbol: "" },
        params: { ...base, makerTimeoutSec: String(val) },
        makerLegMode: "AutoLowFee",
        protectOrders: true,
        enabled: true,
        recordOnly: false,
      });
      expect(res.ok).toBe(expectedOk);
      if (!res.ok) expect(res.errors.makerTimeoutSec).toBeTruthy();
    }
  });

  it("validateRotationForm enforces protectLiqBufferPct in [0.2, 25]", () => {
    const base = Object.fromEntries(
      ROTATION_NUMERIC_KEYS.map((k) => [k, String(DEFAULT_ROTATION_PARAMS[k])]),
    ) as Record<(typeof ROTATION_NUMERIC_KEYS)[number], string>;
    for (const [val, expectedOk] of [
      [0.1, false],
      [0.2, true],
      [25, true],
      [25.1, false],
    ] as const) {
      const res = validateRotationForm({
        id: null,
        legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
        legB: { exchangeId: "arcus", accountId: "acc-b", symbol: "" },
        params: { ...base, protectLiqBufferPct: String(val) },
        makerLegMode: "AutoLowFee",
        protectOrders: true,
        enabled: true,
        recordOnly: false,
      });
      expect(res.ok).toBe(expectedOk);
      if (!res.ok) expect(res.errors.protectLiqBufferPct).toBeTruthy();
    }
  });
});
