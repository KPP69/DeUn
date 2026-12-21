import { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, EmptyState, SymbolLabel, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty, fmtTimeSmart } from "../../lib/format";
import type { AccountView, OrderInfo } from "../../lib/types";
import { orderMapKey, originLabel, statusTone, STATUS_LABEL } from "../../hooks/useTradingData";

export function AccountCell({
  accountId,
  exchangeId,
  labelOf,
  venueName,
}: {
  accountId: string;
  exchangeId: string;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
}) {
  const text = `${labelOf(accountId)} · ${venueName(exchangeId)}`;
  return (
    <Tooltip content={text}>
      <span className="block w-full truncate">{text}</span>
    </Tooltip>
  );
}

export default function OrdersSection({
  openOrders,
  tradeAccounts,
  loading,
  error,
  onRetry,
  labelOf,
  venueName,
  cancelingIds,
  onCancel,
}: {
  openOrders: OrderInfo[];
  tradeAccounts: AccountView[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
  cancelingIds: ReadonlySet<string>;
  onCancel: (o: OrderInfo) => void;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);

  if (loading) {
    return <PageState loading loadingText="加载委托挂单…" />;
  }
  if (error && openOrders.length === 0) {
    return (
      <PageState
        error={`委托加载失败：${error}`}
        onRetry={onRetry}
      />
    );
  }

  return (
    <div>
      {error && (
        <div className="mb-2 flex items-center justify-between gap-2 rounded-[var(--r-md)] border border-[var(--amber-bdr)] bg-[var(--amber-bg)] px-3 py-1.5 text-[11.5px] text-[var(--amber)]">
          <span className="truncate">委托刷新暂时失败（保留上次数据）：{error}</span>
          <Button size="sm" variant="secondary" onClick={onRetry}>
            重试
          </Button>
        </div>
      )}
      <>
          {tradeAccounts.length === 0 ? (
            <EmptyState>还没有可交易账户 — 先在账户中心添加并连接。</EmptyState>
          ) : openOrders.length === 0 ? (
            <EmptyState>当前无活动委托挂单。</EmptyState>
          ) : (
            <DataTable
              headers={["时间", "账户 · 交易所", "标的", "方向", "数量", "价格", "状态", "来源", "操作"]}
              minWidth={860}
              colWidths={["12%", "16%", "11%", "6%", "10%", "11%", "11%", "12%", "11%"]}
              rows={openOrders.map((o) => [
                <span key="t" className="num whitespace-nowrap">{fmtTimeSmart(o.createdAt)}</span>,
                <AccountCell
                  key="a"
                  accountId={o.accountId}
                  exchangeId={o.exchangeId}
                  labelOf={labelOf}
                  venueName={venueName}
                />,
                <SymbolLabel key="s" symbol={o.symbol} exchangeId={o.exchangeId} />,
                <span key="d" className="whitespace-nowrap">
                  <Badge variant="tag" tone={o.side === "buy" ? "up" : "down"}>{o.side === "buy" ? "买" : "卖"}</Badge>
                </span>,
                <span key="q" className="num font-medium whitespace-nowrap">{fmtQty(o.quantity)}</span>,
                <span key="p" className="num font-medium whitespace-nowrap">{fmtPrice(o.price)}</span>,
                <span key="st" className="whitespace-nowrap">
                  <Badge tone={statusTone(o.status)}>{STATUS_LABEL[o.status] ?? o.status}</Badge>
                </span>,
                <span key="o" className="block truncate">{originLabel(o.origin)}</span>,
                <span key="c" className="whitespace-nowrap">
                  <Button
                    variant="ghost-danger"
                    size="sm"
                    disabled={cancelingIds.has(orderMapKey(o.accountId, o.orderId || o.clientOrderId))}
                    onClick={() => setPendingCancel(o)}
                  >
                    {cancelingIds.has(orderMapKey(o.accountId, o.orderId || o.clientOrderId)) ? "撤单中…" : "撤单"}
                  </Button>
                </span>,
              ])}
            />
          )}
      </>

      <ConfirmDialog
        open={pendingCancel != null}
        title="确认撤单"
        confirmText="确认撤单"
        message={
          pendingCancel && (
            <div className="space-y-1 text-[13px]">
              <div>
                {displaySymbol(pendingCancel.symbol)} ·{" "}
                {pendingCancel.side === "buy" ? "买入" : "卖出"} {fmtQty(pendingCancel.quantity)}
                {pendingCancel.price != null ? ` @ ${fmtPrice(pendingCancel.price)}` : ""}
              </div>
              {(pendingCancel.origin.startsWith("strategy:") ||
                pendingCancel.origin.startsWith("protect:") ||
                pendingCancel.origin.startsWith("rescue:")) && (
                <div className="text-ds-warn text-xs">
                  这笔单由{originLabel(pendingCancel.origin)}挂出，撤单会影响策略或持仓保护。
                </div>
              )}
            </div>
          )
        }
        onConfirm={() => {
          if (pendingCancel) {
            const o = pendingCancel;
            setPendingCancel(null);
            void onCancel(o);
          }
        }}
        onCancel={() => setPendingCancel(null)}
      />
    </div>
  );
}
