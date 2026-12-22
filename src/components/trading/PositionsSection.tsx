import React, { useEffect, useMemo, useState } from "react";
import {
  Badge,
  Button,
  ConfirmDialog,
  Icon,
  SplitPair,
  SymbolLabel,
} from "../ui";
import { displaySymbol, splitSymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty } from "../../lib/format";
import type { OrderInfo, StrategyView } from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";
import {
  orderMapKey,
  protectionFor,
  statusTone,
  tpslLabel,
  STATUS_LABEL,
  type PositionRow,
} from "../../hooks/useTradingData";

const KIND_LABEL: Record<string, string> = {
  spread: "均值回归",
  rotation: "费率轮换",
};

type Group = {
  key: string;
  strategy: StrategyView | null;
  rows: PositionRow[];
};

const FRESH_MS = 10_000;

function useSingleBookFresh(adapterId: string, symbol: string): boolean {
  const ts = useLiveStore((s) => s.books[`${adapterId}:${symbol}`]?.ts ?? 0);
  const [expired, setExpired] = useState(() => ts === 0 || Date.now() - ts > FRESH_MS);
  useEffect(() => {
    if (ts === 0) {
      setExpired(true);
      return;
    }
    const remaining = Math.max(0, FRESH_MS - (Date.now() - ts));
    if (remaining === 0) {
      setExpired(true);
      return;
    }
    setExpired(false);
    const t = setTimeout(() => setExpired(true), remaining + 16);
    return () => clearTimeout(t);
  }, [ts]);
  return ts > 0 && !expired;
}

const FreshnessBadge = React.memo(function FreshnessBadge({
  adapterId,
  symbol,
  enabled,
  children,
}: {
  adapterId: string;
  symbol: string;
  enabled: boolean;
  children: (fresh: boolean) => React.ReactNode;
}) {
  const fresh = useSingleBookFresh(adapterId, symbol);
  return <>{children(enabled && fresh)}</>;
});

function fmtSignedUsd(v: number, withDollar = true): { text: string; cls: string } {
  if (!Number.isFinite(v)) return { text: "—", cls: "text-ds-text-3" };
  const norm = Math.abs(v) < 0.005 ? 0 : v;
  const sign = norm > 0 ? "+" : norm < 0 ? "-" : "";
  const abs = Math.abs(norm).toFixed(2);
  const cls = norm > 0 ? "text-ds-up" : norm < 0 ? "text-ds-down" : "text-ds-text-2";
  return { text: `${sign}${withDollar ? "$" : ""}${abs}`, cls };
}

function fmtNotional(qty: number, markPrice: number): string {
  const n = Math.abs(qty * markPrice);
  if (!Number.isFinite(n) || n <= 0) return "";
  if (n < 1) return `~$${n.toFixed(2)}`;
  return `~$${Math.round(n).toLocaleString("en-US")}`;
}

function fmtHoldDuration(openedAtMs: number | null | undefined, nowMs: number): string | null {
  if (openedAtMs == null || !Number.isFinite(openedAtMs) || openedAtMs <= 0) return null;
  const diffSec = Math.max(0, Math.floor((nowMs - openedAtMs) / 1000));
  const hours = Math.floor(diffSec / 3600);
  const mins = Math.floor((diffSec % 3600) / 60);
  if (hours > 0) return `${hours}h ${mins}m`;
  if (mins > 0) return `${mins}m`;
  return `${diffSec}s`;
}

function fmtNextSettlement(nextFundingTimeMs: number | null | undefined, nowMs: number): string | null {
  if (nextFundingTimeMs == null || !Number.isFinite(nextFundingTimeMs) || nextFundingTimeMs <= 0) {
    return null;
  }
  const diffMin = Math.max(0, Math.ceil((nextFundingTimeMs - nowMs) / 60_000));
  if (diffMin >= 60) {
    const h = Math.floor(diffMin / 60);
    const m = diffMin % 60;
    return m > 0 ? `${h}h ${m}m 后结算` : `${h}h 后结算`;
  }
  return `${diffMin}m 后结算`;
}

function computeSpreadMetrics(
  rows: PositionRow[],
  targetBps: number | null,
  strat?: StrategyView | null,
): { entryBps: number; markBps: number; effectiveTargetBps: number | null; revertPct: number | null } | null {
  const longLeg = rows.find((r) => r.side === "long");
  const shortLeg = rows.find((r) => r.side === "short");
  if (!longLeg || !shortLeg) return null;
  const prices = [longLeg.entryPrice, shortLeg.entryPrice, longLeg.markPrice, shortLeg.markPrice];
  if (prices.some((px) => !(px > 0) || !Number.isFinite(px))) return null;
  const avgEntry = (longLeg.entryPrice + shortLeg.entryPrice) / 2;
  const avgMark = (longLeg.markPrice + shortLeg.markPrice) / 2;
  const entryBps = ((shortLeg.entryPrice - longLeg.entryPrice) / avgEntry) * 10000;
  const markBps = ((shortLeg.markPrice - longLeg.markPrice) / avgMark) * 10000;
  // midlineBps is defined in (A - B) orientation; when long leg is A, (short - long) = (B - A) = -(A - B).
  const isLongA =
    strat != null &&
    longLeg.accountId === strat.legA.accountId &&
    longLeg.adapterId === strat.legA.exchangeId;
  const effectiveTargetBps =
    targetBps != null && Number.isFinite(targetBps)
      ? isLongA
        ? -targetBps
        : targetBps
      : null;
  let revertPct: number | null = null;
  if (effectiveTargetBps != null) {
    const span = Math.abs(entryBps - effectiveTargetBps);
    if (span > 0.1) {
      const moved =
        entryBps >= effectiveTargetBps ? entryBps - markBps : markBps - entryBps;
      revertPct = Math.max(0, Math.min(100, (moved / span) * 100));
    }
  }
  return { entryBps, markBps, effectiveTargetBps, revertPct };
}

function legFundingRateBps(strat: StrategyView, p: PositionRow): number | null {
  const live = strat.rotationLive;
  if (!live) return null;
  const pSym = p.symbol.toLowerCase();
  const matchLeg = (leg: StrategyView["legA"], exact: boolean) => {
    if (p.accountId !== leg.accountId || p.adapterId !== leg.exchangeId) return false;
    const sym = leg.symbol.toLowerCase();
    return !exact || !sym || pSym === sym;
  };
  if (matchLeg(strat.legA, true)) return live.rateA1hBps ?? null;
  if (matchLeg(strat.legB, true)) return live.rateB1hBps ?? null;
  if (matchLeg(strat.legA, false)) return live.rateA1hBps ?? null;
  if (matchLeg(strat.legB, false)) return live.rateB1hBps ?? null;
  return null;
}

function summarizeGroupMetrics(rows: PositionRow[]) {
  const netExposure = rows.reduce(
    (s, r) => s + (r.side === "long" ? Math.abs(r.qty) : -Math.abs(r.qty)),
    0,
  );
  const isHedged = rows.length >= 2 && Math.abs(netExposure) < 1e-6;
  const uniqueQtys = [...new Set(rows.map((r) => fmtQty(Math.abs(r.qty))))];
  const qtySummary = uniqueQtys.length === 1 ? uniqueQtys[0] : uniqueQtys.join(" / ");
  const legNotionals = rows
    .map((r) => Math.abs(r.qty * r.markPrice))
    .filter((n) => Number.isFinite(n) && n > 0);
  const avgNotional =
    legNotionals.length > 0
      ? legNotionals.reduce((a, b) => a + b, 0) / legNotionals.length
      : 0;
  return { netExposure, isHedged, qtySummary, avgNotional };
}

function toggleKeyDown(e: React.KeyboardEvent, fn: () => void, selfOnly = false) {
  if ((e.key === "Enter" || e.key === " ") && (!selfOnly || e.target === e.currentTarget)) {
    e.preventDefault();
    fn();
  }
}

function StrategyGroupCard({
  strat,
  rows,
  isCollapsed,
  onToggle,
  hasWarn = false,
  accentCls,
  titleBadge,
  qtySub,
  metricCol,
  pnlMain,
  pnlSub,
  closingStrategyId,
  onRequestClose,
  children,
}: {
  strat: StrategyView;
  rows: PositionRow[];
  isCollapsed: boolean;
  onToggle: () => void;
  hasWarn?: boolean;
  accentCls: string;
  titleBadge?: React.ReactNode;
  qtySub?: React.ReactNode;
  metricCol: React.ReactNode;
  pnlMain: { text: string; cls: string };
  pnlSub?: React.ReactNode;
  closingStrategyId: string | null;
  onRequestClose: (strat: StrategyView) => void;
  children: React.ReactNode;
}) {
  const firstSym = rows[0]?.symbol ?? "";
  const baseSym = firstSym ? displaySymbol(firstSym) : (strat.activeSymbol ?? "—");
  const { netExposure, isHedged, qtySummary, avgNotional } = summarizeGroupMetrics(rows);

  return (
    <div
      className={`rounded-lg border ${
        hasWarn ? "border-ds-warn/45" : "border-ds-line"
      } bg-ds-panel overflow-x-auto`}
    >
      <div
        role="button"
        tabIndex={0}
        aria-expanded={!isCollapsed}
        onClick={onToggle}
        onKeyDown={(e) => toggleKeyDown(e, onToggle)}
        className="relative pos-grid px-4 py-3 cursor-pointer hover:bg-ds-hover/70 transition-colors"
      >
        <span className={`absolute left-0 top-0 bottom-0 w-0.5 ${accentCls}`} />

        <div className="min-w-0">
          <div className="flex items-center gap-1.5">
            <Icon
              name="chevron-down"
              size={12}
              className={`text-ds-accent shrink-0 transition-transform ${
                isCollapsed ? "-rotate-90" : ""
              }`}
            />
            <span className="font-semibold text-sm text-ds-text-1 tracking-tight truncate">
              {baseSym}
            </span>
            {titleBadge}
          </div>
          <div className="pl-4 text-xs text-ds-text-3 mt-0.5">
            {KIND_LABEL[strat.kind] ?? strat.kind} · {rows.length}腿
          </div>
        </div>

        <div>
          {isHedged ? (
            <span className="inline-flex items-center gap-1.5 text-[11px] text-ds-up whitespace-nowrap">
              <span className="w-1.5 h-1.5 rounded-full bg-ds-up shrink-0" />
              已对冲
            </span>
          ) : (
            <Badge tone="warn">
              敞口 {netExposure > 0 ? "+" : ""}
              {fmtQty(netExposure)}
            </Badge>
          )}
        </div>

        <div className="num">
          <div className="text-sm font-medium text-ds-text-1 whitespace-nowrap">
            {qtySummary}{" "}
            {avgNotional > 0 && (
              <span className="text-xs font-normal text-ds-text-3">
                {fmtNotional(1, avgNotional)}
              </span>
            )}
          </div>
          {qtySub}
        </div>

        <div className="num min-w-0">{metricCol}</div>

        <div className="num text-right">
          <div className={`text-sm font-semibold ${pnlMain.cls}`}>{pnlMain.text}</div>
          {pnlSub}
        </div>

        <div className="text-right" onClick={(e) => e.stopPropagation()}>
          <Button
            variant="danger"
            size="sm"
            loading={closingStrategyId === strat.id}
            disabled={closingStrategyId !== null}
            onClick={() => onRequestClose(strat)}
          >
            策略平仓
          </Button>
        </div>
      </div>

      {!isCollapsed && children}
    </div>
  );
}

function PositionLegRow({
  p,
  venueLabel,
  middleCol = <span />,
  rightDetailCol = <span />,
  actionCol = <div />,
  showQuote = true,
  onClick,
  onKeyDown,
}: {
  p: PositionRow;
  venueLabel: string;
  middleCol?: React.ReactNode;
  rightDetailCol?: React.ReactNode;
  actionCol?: React.ReactNode;
  showQuote?: boolean;
  onClick?: () => void;
  onKeyDown?: (e: React.KeyboardEvent) => void;
}) {
  const lf = fmtSignedUsd(p.unrealizedPnl, true);
  const parsed = showQuote ? splitSymbol(p.symbol, { exchangeId: p.adapterId }) : null;
  const legNotional = fmtNotional(p.qty, p.markPrice);

  return (
    <div
      role={onClick ? "button" : undefined}
      tabIndex={onClick ? 0 : undefined}
      onClick={onClick}
      onKeyDown={onKeyDown}
      className={`pos-grid px-4 py-2 border-t border-ds-line/55 bg-ds-bg-2 hover:bg-ds-hover/60 transition-colors text-xs${
        onClick ? " cursor-pointer" : ""
      }`}
    >
      {showQuote ? (
        <div className="relative pl-3 min-w-0 truncate">
          <span className="absolute left-0 top-0.5 bottom-0.5 w-0.5 rounded-full bg-ds-line-strong" />
          <span className="text-ds-text-1 font-medium">{venueLabel}</span>
          {parsed?.quote && (
            <span className="text-ds-text-3 ml-1.5 text-[11px]">{parsed.quote}</span>
          )}
        </div>
      ) : (
        <div className="min-w-0 flex items-center gap-2 truncate">
          <span className="text-ds-text-1 font-medium truncate">{venueLabel}</span>
          <SymbolLabel symbol={p.symbol} exchangeId={p.adapterId} />
        </div>
      )}

      <div>
        <Badge variant="tag" tone={p.side === "long" ? "up" : "down"}>
          {p.side === "long" ? "多" : "空"}
        </Badge>
      </div>

      <div className="num text-ds-text-1 font-medium whitespace-nowrap">
        {fmtQty(Math.abs(p.qty))}{" "}
        {legNotional && (
          <span className="text-[11px] font-normal text-ds-text-3">{legNotional}</span>
        )}
      </div>

      <div className="num leg-detail-grid">
        <span className="whitespace-nowrap">
          <SplitPair
            left={fmtPrice(p.entryPrice)}
            right={fmtPrice(p.markPrice)}
            separator="→"
            leftClassName="text-ds-text-1 font-medium"
            rightClassName="text-ds-text-2"
          />
        </span>
        {middleCol}
        {rightDetailCol}
      </div>

      <div className={`num font-medium text-right ${lf.cls}`}>{lf.text}</div>

      {actionCol}
    </div>
  );
}

function ProtTriggerText({
  label,
  value,
  protectExpected,
}: {
  label: string;
  value: number | null;
  protectExpected: boolean;
}) {
  const cls =
    value != null
      ? "text-ds-text-2"
      : protectExpected
        ? "text-ds-warn font-medium"
        : "text-ds-text-3";
  return (
    <>
      {label}{" "}
      <span className={cls}>
        {value != null ? fmtPrice(value) : protectExpected ? "待补挂" : "—"}
      </span>
    </>
  );
}

export default function PositionsSection({
  positions,
  openOrders,
  listsLoading = false,
  tradable,
  venueName,
  strategyFor,
  expandedKey,
  onToggleExpand,
  onClose,
  onProtect,
  onCloseStrategy,
  closingStrategyId,
  cancelingIds,
  onCancelOrder,
}: {
  positions: PositionRow[];
  openOrders: OrderInfo[];
  listsLoading?: boolean;
  tradable: Set<string>;
  venueName: (id: string) => string;
  strategyFor: (accountId: string, symbol: string) => StrategyView | null;
  expandedKey: string | null;
  onToggleExpand: (key: string) => void;
  onClose: (p: PositionRow) => void;
  onProtect: (p: PositionRow) => void;
  onCloseStrategy: (strategyId: string) => Promise<void>;
  closingStrategyId: string | null;
  cancelingIds: ReadonlySet<string>;
  onCancelOrder: (o: OrderInfo) => void;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);
  const [pendingStrategyClose, setPendingStrategyClose] = useState<StrategyView | null>(null);
  const [collapsedGroups, setCollapsedGroups] = useState<Record<string, boolean>>({});

  const nowMs = Date.now();
  const positionKey = (p: PositionRow) => `${p.accountId}:${p.symbol}:${p.side}`;

  const toggleGroup = (key: string) => {
    setCollapsedGroups((cur) => ({ ...cur, [key]: !cur[key] }));
  };

  const groups = useMemo<Group[]>(() => {
    const map = new Map<string, Group>();
    for (const p of positions) {
      const strat = strategyFor(p.accountId, p.symbol);
      const key = strat ? strat.id : "__manual__";
      const g = map.get(key);
      if (g) g.rows.push(p);
      else map.set(key, { key, strategy: strat, rows: [p] });
    }
    const list = [...map.values()];
    list.sort((a, b) => {
      if (a.strategy && !b.strategy) return -1;
      if (!a.strategy && b.strategy) return 1;
      return a.key.localeCompare(b.key);
    });
    return list;
  }, [positions, strategyFor]);

  return (
    <div className="space-y-3">
      {groups.length === 0 ? (
        <div className="rounded-lg border border-ds-line bg-ds-panel px-4 py-10 text-center text-xs text-ds-text-3">
          暂无真实持仓 — 连接账户后，交易所同步到的当前持仓会显示在这里。
        </div>
      ) : (
        groups.map((g) => {
          const strat = g.strategy;
          const isCollapsed = Boolean(collapsedGroups[g.key]);

          if (strat && strat.kind === "rotation") {
            const live = strat.rotationLive ?? null;
            const pricePnl = g.rows.reduce((s, r) => s + r.unrealizedPnl, 0);
            const accruedFunding = Number.isFinite(live?.accruedFundingUsd)
              ? (live?.accruedFundingUsd ?? 0)
              : 0;
            const totalFmt = fmtSignedUsd(pricePnl + accruedFunding, true);
            const priceFmt = fmtSignedUsd(pricePnl, false);
            const fundFmt = fmtSignedUsd(accruedFunding, false);
            const { isHedged } = summarizeGroupMetrics(g.rows);
            const holdText = fmtHoldDuration(live?.openedAtMs, nowMs);
            const settleText = fmtNextSettlement(live?.nextFundingTimeMs, nowMs);

            const markPrices = g.rows.map((r) => r.markPrice).filter((px) => px > 0);
            const avgMark =
              markPrices.length > 0
                ? markPrices.reduce((a, b) => a + b, 0) / markPrices.length
                : null;
            const corrLow = live?.corridorLowerPx ?? null;
            const corrHigh = live?.corridorUpperPx ?? null;
            const hasCorridor =
              corrLow != null && corrHigh != null && avgMark != null && corrHigh > corrLow;
            const corrPct = hasCorridor
              ? Math.max(3, Math.min(97, ((avgMark - corrLow) / (corrHigh - corrLow)) * 100))
              : null;
            const nearEdge = corrPct != null && (corrPct > 88 || corrPct < 12);
            const rawNetApr =
              live?.netAprPct != null && Number.isFinite(live.netAprPct) ? live.netAprPct : null;
            const netApr =
              rawNetApr != null ? (Math.abs(rawNetApr) < 0.05 ? 0 : rawNetApr) : null;
            const aprNeg = netApr != null && netApr < 0;

            const legProtections = g.rows.map((p) =>
              protectionFor(p.accountId, p.symbol, openOrders, p),
            );
            const protectExpected =
              strat.rotationParams?.protectOrders !== false &&
              !listsLoading &&
              live != null &&
              live.phase === "holding";
            const missingProtect =
              protectExpected && legProtections.some((pr) => pr.sl == null || pr.tp == null);
            const hasWarn = nearEdge || aprNeg || missingProtect || !isHedged;

            return (
              <StrategyGroupCard
                key={`grp:${g.key}`}
                strat={strat}
                rows={g.rows}
                isCollapsed={isCollapsed}
                onToggle={() => toggleGroup(g.key)}
                hasWarn={hasWarn}
                accentCls={hasWarn ? "bg-ds-warn" : "bg-ds-accent"}
                titleBadge={
                  missingProtect ? (
                    <Badge variant="tag" tone="warn">
                      缺保护
                    </Badge>
                  ) : undefined
                }
                qtySub={
                  holdText ? (
                    <div className="text-xs text-ds-text-3 mt-0.5">持仓 {holdText}</div>
                  ) : undefined
                }
                metricCol={
                  <>
                    <div className="flex items-center gap-2 text-xs whitespace-nowrap">
                      {netApr != null ? (
                        <span className={`font-semibold ${aprNeg ? "text-ds-down" : "text-ds-up"}`}>
                          年化 {netApr > 0 ? "+" : ""}
                          {netApr.toFixed(1)}%
                        </span>
                      ) : (
                        <span className="text-ds-text-3">年化 —</span>
                      )}
                      {settleText && <span className="text-ds-text-3">· {settleText}</span>}
                    </div>
                    {hasCorridor && corrPct != null ? (
                      <div className="flex items-center gap-2 text-[11px] text-ds-text-3 mt-1.5">
                        <span>{fmtPrice(corrLow)}</span>
                        <div className="relative h-1 rounded-full bg-ds-line flex-1 max-w-[160px]">
                          <div
                            className="absolute top-0 bottom-0 rounded-full bg-ds-accent/35"
                            style={{ left: "12%", right: "12%" }}
                          />
                          <div
                            className={`absolute top-1/2 w-2 h-2 rounded-full -translate-x-1/2 -translate-y-1/2 border border-ds-panel ${
                              nearEdge ? "bg-ds-warn" : "bg-ds-up"
                            }`}
                            style={{ left: `${corrPct.toFixed(1)}%` }}
                          />
                        </div>
                        <span className={nearEdge ? "text-ds-warn font-medium" : ""}>
                          {fmtPrice(corrHigh)}
                        </span>
                      </div>
                    ) : (
                      <div className="text-[11px] text-ds-text-3 mt-1">价格走廊同步中</div>
                    )}
                  </>
                }
                pnlMain={totalFmt}
                pnlSub={
                  <div className="text-[11px] text-ds-text-3 mt-0.5 whitespace-nowrap">
                    价差 <span className={priceFmt.cls}>{priceFmt.text}</span> · 费率{" "}
                    <span className={fundFmt.cls}>{fundFmt.text}</span>
                  </div>
                }
                closingStrategyId={closingStrategyId}
                onRequestClose={setPendingStrategyClose}
              >
                {g.rows.map((p, idx) => {
                  const prot = legProtections[idx];
                  const rateBps = legFundingRateBps(strat, p);
                  const ratePctRaw =
                    rateBps != null && Number.isFinite(rateBps) ? rateBps / 100 : null;
                  const ratePct =
                    ratePctRaw != null && Math.abs(ratePctRaw) < 0.00005 ? 0 : ratePctRaw;
                  const receivesFunding =
                    ratePct != null && ratePct !== 0
                      ? p.side === "long"
                        ? ratePct < 0
                        : ratePct > 0
                      : null;

                  return (
                    <PositionLegRow
                      key={positionKey(p)}
                      p={p}
                      venueLabel={venueName(p.adapterId)}
                      middleCol={
                        <span className="flex items-center gap-1 whitespace-nowrap">
                          {ratePct != null ? (
                            receivesFunding != null ? (
                              <>
                                <span className={receivesFunding ? "text-ds-up" : "text-ds-down"}>
                                  {ratePct > 0 ? "+" : ""}
                                  {ratePct.toFixed(4)}%/h
                                </span>
                                <Badge variant="tag" tone={receivesFunding ? "up" : "down"}>
                                  {receivesFunding ? "收" : "付"}
                                </Badge>
                              </>
                            ) : (
                              <span className="text-ds-text-3">0.0000%/h</span>
                            )
                          ) : (
                            <span className="text-ds-text-3">—</span>
                          )}
                        </span>
                      }
                      rightDetailCol={
                        <span className="text-[11px] text-ds-text-3 whitespace-nowrap text-right">
                          <ProtTriggerText label="SL" value={prot.sl} protectExpected={protectExpected} />{" "}
                          ·{" "}
                          <ProtTriggerText label="TP" value={prot.tp} protectExpected={protectExpected} />
                        </span>
                      }
                    />
                  );
                })}
              </StrategyGroupCard>
            );
          }

          if (strat) {
            const netPnl = g.rows.reduce((s, r) => s + r.unrealizedPnl, 0);
            const netPnlFmt = fmtSignedUsd(netPnl, true);
            const { avgNotional } = summarizeGroupMetrics(g.rows);
            const targetBps =
              typeof strat.params?.midlineBps === "number" ? strat.params.midlineBps : null;
            const spread = computeSpreadMetrics(g.rows, targetBps, strat);
            const rawRoiPct = avgNotional > 0 ? (netPnl / avgNotional) * 100 : null;
            const roiPct =
              rawRoiPct != null && Number.isFinite(rawRoiPct)
                ? Math.abs(rawRoiPct) < 0.005
                  ? 0
                  : rawRoiPct
                : null;

            return (
              <StrategyGroupCard
                key={`grp:${g.key}`}
                strat={strat}
                rows={g.rows}
                isCollapsed={isCollapsed}
                onToggle={() => toggleGroup(g.key)}
                accentCls="bg-ds-up"
                metricCol={
                  spread ? (
                    <>
                      <div className="flex items-center gap-2 text-xs whitespace-nowrap">
                        <span className="font-medium text-ds-text-1">
                          {spread.entryBps >= 0 ? "+" : ""}
                          {spread.entryBps.toFixed(1)} → {spread.markBps >= 0 ? "+" : ""}
                          {spread.markBps.toFixed(1)} bps
                        </span>
                        {spread.effectiveTargetBps != null && (
                          <span className="text-ds-text-3">
                            · 目标 {spread.effectiveTargetBps >= 0 ? "+" : ""}
                            {spread.effectiveTargetBps.toFixed(1)}
                          </span>
                        )}
                      </div>
                      {spread.revertPct != null && (
                        <div className="flex items-center gap-2 text-[11px] text-ds-text-3 mt-1.5">
                          <div className="relative h-1 rounded-full bg-ds-line flex-1 max-w-[160px]">
                            <div
                              className="absolute top-0 bottom-0 left-0 rounded-full bg-ds-up"
                              style={{ width: `${spread.revertPct.toFixed(0)}%` }}
                            />
                          </div>
                          <span className="text-ds-up">{spread.revertPct.toFixed(0)}%</span>
                        </div>
                      )}
                    </>
                  ) : (
                    <span className="text-xs text-ds-text-3">—</span>
                  )
                }
                pnlMain={netPnlFmt}
                pnlSub={
                  roiPct != null ? (
                    <div className="text-[11px] text-ds-text-3 mt-0.5">
                      {roiPct > 0 ? "+" : ""}
                      {roiPct.toFixed(2)}%
                    </div>
                  ) : undefined
                }
                closingStrategyId={closingStrategyId}
                onRequestClose={setPendingStrategyClose}
              >
                {g.rows.map((p) => (
                  <PositionLegRow key={positionKey(p)} p={p} venueLabel={venueName(p.adapterId)} />
                ))}
              </StrategyGroupCard>
            );
          }

          const manTotalFmt = fmtSignedUsd(
            g.rows.reduce((s, r) => s + r.unrealizedPnl, 0),
            true,
          );

          return (
            <div
              key={`grp:${g.key}`}
              className="rounded-lg border border-ds-line bg-ds-panel overflow-x-auto"
            >
              <div
                role="button"
                tabIndex={0}
                aria-expanded={!isCollapsed}
                onClick={() => toggleGroup(g.key)}
                onKeyDown={(e) => toggleKeyDown(e, () => toggleGroup(g.key))}
                className="pos-grid px-4 py-2.5 cursor-pointer hover:bg-ds-hover/70 transition-colors"
              >
                <div className="flex items-center gap-1.5">
                  <Icon
                    name="chevron-down"
                    size={12}
                    className={`text-ds-text-2 shrink-0 transition-transform ${
                      isCollapsed ? "-rotate-90" : ""
                    }`}
                  />
                  <span className="font-semibold text-sm text-ds-text-1">手动持仓</span>
                </div>
                <div className="text-xs text-ds-text-3">{g.rows.length} 笔</div>
                <div />
                <div />
                <div className={`num text-sm font-semibold text-right ${manTotalFmt.cls}`}>
                  {manTotalFmt.text}
                </div>
                <div />
              </div>

              {!isCollapsed &&
                g.rows.map((p) => {
                  const key = positionKey(p);
                  const isExpanded = expandedKey === key;
                  const prot = protectionFor(p.accountId, p.symbol, openOrders, p);
                  const canAct = tradable.has(p.adapterId) && Math.abs(p.qty) > 0;
                  const hasProt = prot.tp != null || prot.sl != null;

                  return (
                    <React.Fragment key={key}>
                      <FreshnessBadge adapterId={p.adapterId} symbol={p.symbol} enabled={canAct}>
                        {(act) => (
                      <>
                      <PositionLegRow
                        p={p}
                        venueLabel={venueName(p.adapterId)}
                        showQuote={false}
                        onClick={() => onToggleExpand(key)}
                        onKeyDown={(e) => toggleKeyDown(e, () => onToggleExpand(key), true)}
                        rightDetailCol={
                          <span
                            className="text-[11px] text-ds-text-3 whitespace-nowrap text-right"
                            onClick={(e) => {
                              if (hasProt && act) {
                                e.stopPropagation();
                                onProtect(p);
                              }
                            }}
                            title={hasProt ? "点击编辑止盈止损" : undefined}
                          >
                            {hasProt ? (
                              <>
                                SL{" "}
                                <span className="text-ds-down">
                                  {prot.sl != null ? fmtPrice(prot.sl) : "—"}
                                </span>{" "}
                                · TP{" "}
                                <span className="text-ds-up">
                                  {prot.tp != null ? fmtPrice(prot.tp) : "—"}
                                </span>
                              </>
                            ) : (
                              "无保护单"
                            )}
                          </span>
                        }
                        actionCol={
                          <div
                            className="flex items-center justify-end gap-1 whitespace-nowrap"
                            onClick={(e) => e.stopPropagation()}
                          >
                            <Button
                              variant="danger"
                              size="sm"
                              disabled={!act}
                              onClick={() => onClose(p)}
                            >
                              平仓
                            </Button>
                            <Button
                              variant="ghost"
                              size="sm"
                              aria-label={isExpanded ? "收起保护" : "展开保护"}
                              aria-expanded={isExpanded}
                              onClick={() => onToggleExpand(key)}
                            >
                              <Icon
                                name="chevron-down"
                                size={14}
                                className={`transition-transform duration-ds-fast ease-ds-out ${
                                  isExpanded ? "rotate-180" : ""
                                }`}
                              />
                            </Button>
                          </div>
                        }
                      />

                      {isExpanded && (
                        <div className="border-t border-ds-line bg-ds-bg-2 px-4 py-3 text-left">
                          <div className="flex items-center justify-between mb-2">
                            <span className="font-semibold text-xs text-ds-text-2">保护单</span>
                            {prot.orders.length > 0 && (
                              <Button
                                variant="secondary"
                                size="sm"
                                disabled={!act}
                                onClick={() => onProtect(p)}
                              >
                                编辑保护
                              </Button>
                            )}
                          </div>
                          {prot.orders.length === 0 ? (
                            <div className="flex items-center justify-between gap-3 py-1 text-xs text-ds-text-3">
                              <span>当前无保护单</span>
                              <Button
                                variant="secondary"
                                size="sm"
                                disabled={!act}
                                onClick={() => onProtect(p)}
                              >
                                添加保护
                              </Button>
                            </div>
                          ) : (
                            <div className="overflow-x-auto">
                              <table className="w-full border-collapse text-left">
                                <thead>
                                  <tr className="border-b border-ds-line text-xs text-ds-text-3">
                                    <th className="py-1.5 pr-3 font-medium">订单号</th>
                                    <th className="py-1.5 pr-3 font-medium">类型</th>
                                    <th className="py-1.5 pr-3 font-medium">触发价</th>
                                    <th className="py-1.5 pr-3 font-medium">数量</th>
                                    <th className="py-1.5 px-3 font-medium">状态</th>
                                    <th className="py-1.5 font-medium text-left">操作</th>
                                  </tr>
                                </thead>
                                <tbody>
                                  {prot.orders.map((o) => {
                                    const oid = o.orderId || o.clientOrderId;
                                    const isCanceling = cancelingIds.has(
                                      orderMapKey(o.accountId, oid),
                                    );
                                    return (
                                      <tr
                                        key={oid}
                                        className="border-b border-ds-line/60 last:border-b-0 text-[13px] text-ds-text-1"
                                      >
                                        <td className="py-1.5 pr-3 font-mono num whitespace-nowrap">
                                          {oid}
                                        </td>
                                        <td className="py-1.5 pr-3 whitespace-nowrap">
                                          <Badge
                                            variant="tag"
                                            tone={tpslLabel(o, p) === "tp" ? "up" : "down"}
                                          >
                                            {tpslLabel(o, p) === "tp" ? "止盈" : "止损"}
                                          </Badge>
                                        </td>
                                        <td className="py-1.5 pr-3 num whitespace-nowrap">
                                          {fmtPrice(o.triggerPx)}
                                        </td>
                                        <td className="py-1.5 pr-3 num whitespace-nowrap">
                                          {fmtQty(o.quantity)}
                                        </td>
                                        <td className="py-1.5 px-3 whitespace-nowrap">
                                          <Badge tone={statusTone(o.status)}>
                                            {STATUS_LABEL[o.status] ?? o.status}
                                          </Badge>
                                        </td>
                                        <td className="py-1.5 text-left whitespace-nowrap">
                                          <Button
                                            variant="ghost-danger"
                                            size="sm"
                                            disabled={isCanceling}
                                            onClick={() => setPendingCancel(o)}
                                          >
                                            {isCanceling ? "撤单中…" : "撤单"}
                                          </Button>
                                        </td>
                                      </tr>
                                    );
                                  })}
                                </tbody>
                              </table>
                            </div>
                          )}
                        </div>
                      )}
                      </>
                        )}
                      </FreshnessBadge>
                    </React.Fragment>
                  );
                })}
            </div>
          );
        })
      )}

      <ConfirmDialog
        open={pendingStrategyClose != null}
        title="确认策略平仓"
        confirmText="确认策略平仓"
        message={
          pendingStrategyClose && (
            <div className="text-[13px]">
              将按 IOC 仅减仓平掉策略「
              {KIND_LABEL[pendingStrategyClose.kind] ?? pendingStrategyClose.kind}
              」两腿全部持仓（不自动停用策略）。
            </div>
          )
        }
        onConfirm={async () => {
          if (!pendingStrategyClose) return;
          const id = pendingStrategyClose.id;
          setPendingStrategyClose(null);
          await onCloseStrategy(id);
        }}
        onCancel={() => setPendingStrategyClose(null)}
      />

      <ConfirmDialog
        open={pendingCancel != null}
        title="确认撤单"
        confirmText="确认撤单"
        message={
          pendingCancel && (
            <div className="text-[13px]">
              {displaySymbol(pendingCancel.symbol)} · 触发价{" "}
              {fmtPrice(pendingCancel.triggerPx)}
            </div>
          )
        }
        onConfirm={() => {
          if (pendingCancel) {
            const o = pendingCancel;
            setPendingCancel(null);
            onCancelOrder(o);
          }
        }}
        onCancel={() => setPendingCancel(null)}
      />
    </div>
  );
}
