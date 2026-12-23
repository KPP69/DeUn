import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { dangerExposureSummary, pairHeaderStatus, phaseMeta } from "../strategy/StrategyList";

describe("StrategyList phaseMeta status stratification", () => {
  const base = {
    enabled: true,
    statusPhase: "idle",
    lastError: null as string | null,
    statusNote: null as string | null,
    activeSymbol: null as string | null,
  };

  it("never masks critical phases or lastError when disabled or master off (P1-7)", () => {
    expect(
      phaseMeta({ ...base, enabled: false, statusPhase: "paused", lastError: "err" }, false),
    ).toEqual({
      label: "暂停保护",
      tone: "warn",
      sub: "err",
    });
    expect(
      phaseMeta({ ...base, enabled: false, statusPhase: "rescuing", statusNote: "补平中" }, false),
    ).toEqual({
      label: "补平中",
      tone: "warn",
      sub: "补平中",
    });
    expect(
      phaseMeta({ ...base, enabled: false, statusPhase: "idle", lastError: "API 异常" }, false),
    ).toEqual({
      label: "异常",
      tone: "down",
      sub: "API 异常",
    });
    expect(phaseMeta({ ...base, enabled: false, statusPhase: "idle" }, true)).toEqual({
      label: "已停用",
      tone: "neutral",
      sub: null,
    });
  });

  it("separates transient rescuing and reconciling phases into warn tone", () => {
    expect(phaseMeta({ ...base, statusPhase: "rescuing" })).toEqual({
      label: "补平中",
      tone: "warn",
      sub: "正在对冲残余敞口",
    });
    expect(phaseMeta({ ...base, statusPhase: "rescuing", statusNote: "补平 BTC 0.05" })).toEqual({
      label: "补平中",
      tone: "warn",
      sub: "补平 BTC 0.05",
    });
    expect(phaseMeta({ ...base, statusPhase: "reconciling", statusNote: "核对双腿持仓" })).toEqual({
      label: "对账中",
      tone: "warn",
      sub: "核对双腿持仓",
    });
  });

  it("maps paused to warn 暂停保护 and lastError to down 异常", () => {
    expect(phaseMeta({ ...base, statusPhase: "paused", statusNote: "风控暂停" })).toEqual({
      label: "暂停保护",
      tone: "warn",
      sub: "风控暂停",
    });
    expect(phaseMeta({ ...base, statusPhase: "monitoring", lastError: "保证金不足" })).toEqual({
      label: "异常",
      tone: "down",
      sub: "保证金不足",
    });
  });

  it("maps holding, trading, recording (warmup vs recording), and default monitoring cleanly", () => {
    expect(phaseMeta({ ...base, statusPhase: "holding" })).toEqual({
      label: "持仓中",
      tone: "up",
      sub: null,
    });
    expect(phaseMeta({ ...base, statusPhase: "trading" })).toEqual({
      label: "下单中",
      tone: "info",
      sub: null,
    });
    expect(phaseMeta({ ...base, statusPhase: "recording", statusNote: "预热 12/20" })).toEqual({
      label: "预热 12/20",
      tone: "info",
      sub: null,
    });
    expect(phaseMeta({ ...base, statusPhase: "waiting", statusNote: "锁仓暂停：同组费率轮换持仓 BTC 中" })).toEqual({
      label: "锁仓待命",
      tone: "info",
      sub: "锁仓暂停：同组费率轮换持仓 BTC 中",
    });
    expect(phaseMeta({ ...base, statusPhase: "waiting" })).toEqual({
      label: "锁仓待命",
      tone: "info",
      sub: "同组其他策略持仓中",
    });
    expect(phaseMeta({ ...base, statusPhase: "recording", statusNote: "已录 11 个" })).toEqual({
      label: "录制中",
      tone: "info",
      sub: "已录 11 个",
    });
    expect(phaseMeta({ ...base, statusPhase: "monitoring" })).toEqual({
      label: "监控中",
      tone: "info",
      sub: null,
    });
  });

  it("prop: critical states are never masked by !masterEnabled or !enabled, and disabled/master-off holdings show guard warning", () => {
    fc.assert(
      fc.property(
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("idle", "monitoring", "waiting", "recording", "holding", "trading", "rescuing", "reconciling", "paused"),
        fc.option(fc.string({ minLength: 1, maxLength: 20 }), { nil: null }),
        fc.option(fc.constantFrom("BTC", "ETH", "SOL"), { nil: null }),
        (enabled, masterEnabled, hasLease, statusPhase, lastError, activeSymbol) => {
          const res = phaseMeta(
            { enabled, statusPhase, lastError, statusNote: null, activeSymbol },
            masterEnabled,
            hasLease,
          );
          if (statusPhase === "rescuing") {
            expect(res.label).toBe("补平中");
            expect(res.tone).toBe("warn");
          } else if (statusPhase === "reconciling") {
            expect(res.label).toBe("对账中");
            expect(res.tone).toBe("warn");
          } else if (statusPhase === "paused") {
            expect(res.label).toBe("暂停保护");
            expect(res.tone).toBe("warn");
          } else if (lastError) {
            expect(res.label).toBe("异常");
            expect(res.tone).toBe("down");
          } else if (hasLease || statusPhase === "holding" || statusPhase === "trading" || activeSymbol) {
            if (!masterEnabled) {
              expect(res.label).toBe("总关·护仓");
              expect(res.tone).toBe("warn");
            } else if (!enabled) {
              expect(res.label).toBe("停用·护仓");
              expect(res.tone).toBe("warn");
            }
          }
        },
      ),
    );
  });

  it("dangerExposureSummary uses Chinese phase labels and pairHeaderStatus surfaces reconciling & persisted residual (P1-8)", () => {
    const sub = {
      id: "s-1",
      kind: "rotation" as const,
      enabled: true,
      recordOnly: false,
      mode: "auto" as const,
      legA: { exchangeId: "hyperliquid", accountId: "a1", symbol: "BTC" },
      legB: { exchangeId: "arcus", accountId: "b1", symbol: "BTC-USD" },
      params: {} as never,
      createdAt: 0,
      ordersPlaced: 0,
      statusPhase: "reconciling",
      activeSymbol: "BTC",
    };
    const msg = dangerExposureSummary([sub as never]);
    expect(msg).toContain("[对账中]");
    expect(msg).not.toContain("[reconciling]");

    const pairReconciling = {
      id: "p-1",
      legA: sub.legA,
      legB: sub.legB,
      masterEnabled: true,
      createdAt: 0,
      strategies: [sub],
    };
    expect(pairHeaderStatus(pairReconciling as never)).toEqual({ label: "风险保护", tone: "down" });

    const pairResidual = {
      ...pairReconciling,
      persistedActiveSymbol: "BTC",
      strategies: [{ ...sub, statusPhase: "idle", activeSymbol: null }],
    };
    expect(pairHeaderStatus(pairResidual as never)).toEqual({ label: "残留待核", tone: "warn" });
  });
});
