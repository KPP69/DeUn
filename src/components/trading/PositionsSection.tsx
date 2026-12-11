import React, { useMemo, useState } from "react";
import {
  Badge,
  Button,
  ConfirmDialog,
  DataTable,
  Icon,
  SplitPair,
  SymbolLabel,
  tdClsCompact,
  trCls,
} from "../ui";
import { displaySymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty } from "../../lib/format";
import type { OrderInfo, StrategyView } from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";
import {
  bookFresh,
  protectionFor,
  statusTone,
  tpslLabel,
  STATUS_LABEL,
  type PositionRow,
} from "../../hooks/useTradingData";

const HEADERS = ["策略 / 交易所", "标的", "状态 / 方向", "数量", "价差 / 价格", "盈亏", "操作"];
const COL_WIDTHS = ["15%", "13%", "14%", "13%", "20%", "12%", "13%"];

const KIND_LABEL: Record<string, string> = {
  spread: "均值回归",
};

type Group = {
  key: string;
  strategy: StrategyView | null;
  rows: PositionRow[];
};

function fmtSignedPnl(pnl: number): { text: string; cls: string } {
  const norm = Math.abs(pnl) < 0.005 ? 0 : pnl;
  const cls = norm > 0 ? "text-ds-up" : norm < 0 ? "text-ds-down" : "text-ds-text-2";
  const text = `${norm > 0 ? "+" : ""}${norm.toFixed(2)}`;
  return { text, cls };
}

function computeSpreadText(rows: PositionRow[]): string {
  const longLeg = rows.find((r) => r.side === "long");
  const shortLeg = rows.find((r) => r.side === "short");
  if (!longLeg || !shortLeg) return "—";
  const avgEntry = (longLeg.entryPrice + shortLeg.entryPrice) / 2;
  const avgMark = (longLeg.markPrice + shortLeg.markPrice) / 2;
  if (!(avgEntry > 0) || !(avgMark > 0)) return "—";
  const entryBps = ((shortLeg.entryPrice - longLeg.entryPrice) / avgEntry) * 10000;
  const markBps = ((shortLeg.markPrice - longLeg.markPrice) / avgMark) * 10000;
  const fmt = (v: number) => `${v >= 0 ? "+" : ""}${v.toFixed(1)}`;
  return `${fmt(entryBps)} → ${fmt(markBps)} bps`;
}

export default function PositionsSection({
  positions,
  openOrders,
  tradable,
  venueName,
  strategyFor,
  expandedKey,
  onToggleExpand,
  onClose,
  onProtect,
  onCloseStrategy,
  closingStrategyId,
  cancelingId,
  onCancelOrder,
}: {
  positions: PositionRow[];
  openOrders: OrderInfo[];
  tradable: Set<string>;
  venueName: (id: string) => string;
  strategyFor: (accountId: string, symbol: string) => StrategyView | null;
  expandedKey: string | null;
  onToggleExpand: (key: string) => void;
  onClose: (p: PositionRow) => void;
  onProtect: (p: PositionRow) => void;
  onCloseStrategy: (strategyId: string) => Promise<void>;
  closingStrategyId: string | null;
  cancelingId: string | null;
  onCancelOrder: (o: OrderInfo) => void;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);
  const [pendingStrategyClose, setPendingStrategyClose] = useState<StrategyView | null>(null);
  const [collapsedGroups, setCollapsedGroups] = useState<Record<string, boolean>>({});

  // Subscribe ONLY to a boolean freshness bitmap for current positions so
  // 4Hz orderbook ticks never re-render PositionsSection unless freshness flips.
  const freshnessMask = useLiveStore((s) =>
    positions.map((p) => (bookFresh(s.books[`${p.adapterId}:${p.symbol}`]) ? "1" : "0")).join(""),
  );
  const positionKey = (p: PositionRow) => `${p.accountId}:${p.symbol}`;
  const canTrade = (p: PositionRow) => {
    void freshnessMask;
    return (
      tradable.has(p.adapterId) &&
      Math.abs(p.qty) > 0 &&
      bookFresh(useLiveStore.getState().books[`${p.adapterId}:${p.symbol}`])
    );
  };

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
    <div>
      <DataTable
        headers={HEADERS}
        minWidth={820}
        colWidths={COL_WIDTHS}
        emptyText="暂无真实持仓 — 连接账户后，交易所同步到的当前持仓会显示在这里。"
      >
        {groups.length === 0
          ? undefined
          : groups.flatMap((g) => {
              const strat = g.strategy;

              // Strategy positions: Master-Detail Tree (Option 3)
              if (strat) {
                const isCollapsed = Boolean(collapsedGroups[g.key]);
                const firstSym = g.rows[0]?.symbol ?? "";
                const netPnl = g.rows.reduce((s, r) => s + r.unrealizedPnl, 0);
                const netPnlFmt = fmtSignedPnl(netPnl);
                const netExposure = g.rows.reduce(
                  (s, r) => s + (r.side === "long" ? Math.abs(r.qty) : -Math.abs(r.qty)),
                  0,
                );
                const isHedged = g.rows.length >= 2 && Math.abs(netExposure) < 1e-6;
                const uniqueQtys = [...new Set(g.rows.map((r) => fmtQty(Math.abs(r.qty))))];
                const qtySummary = uniqueQtys.length === 1 ? uniqueQtys[0] : uniqueQtys.join(" / ");
                const spreadText = computeSpreadText(g.rows);

                const masterRow = (
                  <tr
                    key={`grp:${g.key}`}
                    tabIndex={0}
                    onClick={() => toggleGroup(g.key)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        toggleGroup(g.key);
                      }
                    }}
                    className={`${trCls} cursor-pointer bg-ds-panel-2/70`}
                  >
                    <td className={`${tdClsCompact} relative whitespace-nowrap before:content-[''] before:absolute before:left-0 before:top-0 before:bottom-0 before:w-0.5 before:bg-ds-accent/60`}>
                      <span className="inline-flex items-center gap-1.5">
                        <Icon
                          name="chevron-down"
                          size={12}
                          className={`text-ds-accent shrink-0 transition-transform ${
                            isCollapsed ? "-rotate-90" : ""
                          }`}
                        />
                        <span className="font-semibold text-ds-text-1">
                          {KIND_LABEL[strat.kind] ?? strat.kind}
                        </span>
                      </span>
                    </td>
                    <td className={tdClsCompact}>
                      {firstSym ? <SymbolLabel symbol={firstSym} showQuote={false} /> : "—"}
                    </td>
                    <td className={`${tdClsCompact} whitespace-nowrap`}>
                      {isHedged ? (
                        <Badge tone="up">{g.rows.length}腿 · 已对冲</Badge>
                      ) : (
                        <Badge tone="warn">
                          敞口 {netExposure > 0 ? "+" : ""}
                          {fmtQty(netExposure)}
                        </Badge>
                      )}
                    </td>
                    <td className={`${tdClsCompact} num whitespace-nowrap`}>{qtySummary}</td>
                    <td className={`${tdClsCompact} num text-ds-text-2 whitespace-nowrap`}>
                      {spreadText}
                    </td>
                    <td className={`${tdClsCompact} num font-semibold whitespace-nowrap ${netPnlFmt.cls}`}>
                      {netPnlFmt.text}
                    </td>
                    <td
                      className="text-left px-2.5 py-2 whitespace-nowrap"
                      onClick={(e) => e.stopPropagation()}
                    >
                      <Button
                        variant="danger"
                        size="sm"
                        loading={closingStrategyId === strat.id}
                        disabled={closingStrategyId !== null}
                        onClick={() => setPendingStrategyClose(strat)}
                      >
                        策略平仓
                      </Button>
                    </td>
                  </tr>
                );

                const childRows = isCollapsed
                  ? []
                  : g.rows.map((p) => {
                      const pnlFmt = fmtSignedPnl(p.unrealizedPnl);
                      return (
                        <tr
                          key={positionKey(p)}
                          className="h-8 border-t border-ds-line/60 bg-ds-bg-2 hover:bg-ds-hover/70 transition-colors"
                        >
                          <td className="relative pl-7 pr-2.5 py-1.5 text-[12.5px] text-ds-text-2 whitespace-nowrap before:content-[''] before:absolute before:left-3.5 before:top-0 before:bottom-0 before:w-0.5 before:bg-ds-line-strong">
                            <span className="block truncate">{venueName(p.adapterId)}</span>
                          </td>
                          <td className="px-2.5 py-1.5 text-[12.5px]">
                            <SymbolLabel symbol={p.symbol} exchangeId={p.adapterId} />
                          </td>
                          <td className="px-2.5 py-1.5 whitespace-nowrap">
                            <Badge variant="tag" tone={p.side === "long" ? "up" : "down"}>
                              {p.side === "long" ? "多" : "空"}
                            </Badge>
                          </td>
                          <td className="num font-medium px-2.5 py-1.5 text-[12.5px] text-ds-text-1 whitespace-nowrap">
                            {fmtQty(Math.abs(p.qty))}
                          </td>
                          <td className="num px-2.5 py-1.5 text-[12.5px] whitespace-nowrap">
                            <span className="text-ds-text-1 font-medium">{fmtPrice(p.entryPrice)}</span>
                            <span className="text-ds-text-3 mx-1">→</span>
                            <span className="text-ds-text-2">{fmtPrice(p.markPrice)}</span>
                          </td>
                          <td className={`num font-medium px-2.5 py-1.5 text-[12.5px] whitespace-nowrap ${pnlFmt.cls}`}>
                            {pnlFmt.text}
                          </td>
                          <td className="px-2.5 py-1.5" />
                        </tr>
                      );
                    });

                return [masterRow, ...childRows];
              }

              // Manual positions: peer rows with protection drawer & single-leg close
              return g.rows.map((p) => {
                const key = positionKey(p);
                const isExpanded = expandedKey === key;
                const prot = protectionFor(p.accountId, p.symbol, openOrders, p);
                const act = canTrade(p);
                const pnlFmt = fmtSignedPnl(p.unrealizedPnl);
                const hasProt = prot.tp != null || prot.sl != null;

                return (
                  <React.Fragment key={key}>
                    <tr
                      className={`${trCls} cursor-pointer`}
                      tabIndex={0}
                      onClick={() => onToggleExpand(key)}
                      onKeyDown={(e) => {
                        if (e.key === "Enter" && e.target === e.currentTarget) {
                          e.preventDefault();
                          onToggleExpand(key);
                        }
                      }}
                    >
                      <td className={`${tdClsCompact} whitespace-nowrap`}>
                        <span className="text-ds-text-3 text-xs mr-1.5">手动</span>
                        <span className="text-ds-text-1">{venueName(p.adapterId)}</span>
                      </td>
                      <td className={tdClsCompact}>
                        <SymbolLabel symbol={p.symbol} exchangeId={p.adapterId} />
                      </td>
                      <td className={`${tdClsCompact} whitespace-nowrap`}>
                        <span className="inline-flex items-center gap-1.5">
                          <Badge variant="tag" tone={p.side === "long" ? "up" : "down"}>
                            {p.side === "long" ? "多" : "空"}
                          </Badge>
                          {hasProt && (
                            <span
                              className="text-xs text-ds-text-2 hover:text-ds-text-1 cursor-pointer"
                              onClick={(e) => {
                                e.stopPropagation();
                                if (act) onProtect(p);
                              }}
                              title="点击编辑止盈止损"
                            >
                              <SplitPair
                                left={prot.tp != null ? fmtPrice(prot.tp) : "—"}
                                right={prot.sl != null ? fmtPrice(prot.sl) : "—"}
                                leftClassName={prot.tp != null ? "text-ds-up" : "text-ds-text-3"}
                                rightClassName={prot.sl != null ? "text-ds-down" : "text-ds-text-3"}
                              />
                            </span>
                          )}
                        </span>
                      </td>
                      <td className={`${tdClsCompact} num font-medium whitespace-nowrap`}>
                        {fmtQty(Math.abs(p.qty))}
                      </td>
                      <td className={`${tdClsCompact} num whitespace-nowrap`}>
                        <SplitPair
                          left={fmtPrice(p.entryPrice)}
                          right={fmtPrice(p.markPrice)}
                          separator="→"
                          leftClassName="text-ds-text-1 font-medium"
                          rightClassName="text-ds-text-2"
                        />
                      </td>
                      <td className={`${tdClsCompact} num font-medium whitespace-nowrap ${pnlFmt.cls}`}>
                        {pnlFmt.text}
                      </td>
                      <td
                        className="text-left px-2.5 py-2 whitespace-nowrap"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <span className="inline-flex items-center justify-start gap-1">
                          <Button variant="ghost" size="sm" disabled={!act} onClick={() => onClose(p)}>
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
                              className={`transition-transform duration-ds-fast ease-ds-out ${isExpanded ? "rotate-180" : ""}`}
                            />
                          </Button>
                        </span>
                      </td>
                    </tr>
                    {isExpanded && (
                      <tr className="border-t border-ds-line bg-ds-bg-2">
                        <td colSpan={7} className="px-4 py-3 text-left">
                          <div className="flex items-center justify-between mb-2">
                            <span className="font-semibold text-xs text-ds-text-2">保护单</span>
                            {prot.orders.length > 0 && (
                              <Button
                                variant="ghost"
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
                                    const isCanceling = cancelingId === oid;
                                    return (
                                      <tr
                                        key={oid}
                                        className="border-b border-ds-line/60 last:border-b-0 text-[13px] text-ds-text-1"
                                      >
                                        <td className="py-1.5 pr-3 font-mono num whitespace-nowrap">{oid}</td>
                                        <td className="py-1.5 pr-3 whitespace-nowrap">
                                          <Badge variant="tag" tone={tpslLabel(o, p) === "tp" ? "up" : "down"}>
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
                        </td>
                      </tr>
                    )}
                  </React.Fragment>
                );
              });
            })}
      </DataTable>

      <ConfirmDialog
        open={pendingStrategyClose != null}
        title="确认策略平仓"
        confirmText="确认策略平仓"
        message={
          pendingStrategyClose && (
            <div className="text-[13px]">
              将按 IOC 仅减仓平掉策略「{KIND_LABEL[pendingStrategyClose.kind] ?? pendingStrategyClose.kind}」两腿全部持仓（不自动停用策略）。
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
              {displaySymbol(pendingCancel.symbol)} · 触发价 {fmtPrice(pendingCancel.triggerPx)}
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
