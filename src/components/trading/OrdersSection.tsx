import { useState } from "react";
import { Badge, Button, DataTable, SymbolLabel, Tooltip } from "../ui";
import { fmtPrice, fmtQty, fmtTimeSmart } from "../../lib/format";
import type { AccountView, OrderInfo } from "../../lib/types";
import { orderMapKey, originLabel, statusTone, STATUS_LABEL } from "../../hooks/useTradingData";
import { useAsyncAction } from "../../hooks/useAsyncAction";
import { CancelOrderConfirmDialog, TradingTableSection } from "./tradingShared";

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
  const retryAction = useAsyncAction(async () => {
    await Promise.resolve(onRetry());
  });

  const emptyMessage =
    tradeAccounts.length === 0
      ? "还没有可交易账户 — 先在账户中心添加并连接。"
      : "当前无活动委托挂单。";

  return (
    <>
      <TradingTableSection
        loading={loading}
        loadingText="加载委托挂单…"
        error={error}
        errorPrefix="委托加载失败："
        stalePrefix="委托刷新暂时失败（保留上次数据）："
        onRetry={() => void retryAction.run()}
        isEmpty={tradeAccounts.length === 0 || openOrders.length === 0}
        emptyMessage={emptyMessage}
      >
        <DataTable
          headers={["时间", "账户 · 交易所", "标的", "方向", "数量", "价格", "状态", "来源", "操作"]}
          minWidth={940}
          colWidths={["12%", "20%", "12%", "6%", "9%", "10%", "11%", "11%", "9%"]}
          rows={openOrders.map((o) => {
            const isCanceling = cancelingIds.has(orderMapKey(o.accountId, o.orderId || o.clientOrderId));
            return [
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
            <span key="p" className="num font-medium whitespace-nowrap">{fmtPrice(o.price ?? o.triggerPx)}</span>,
            <span key="st" className="whitespace-nowrap">
              <Badge tone={statusTone(o.status)}>{STATUS_LABEL[o.status] ?? o.status}</Badge>
            </span>,
            <span key="o" className="block truncate">{originLabel(o.origin)}</span>,
            <span key="c" className="whitespace-nowrap">
              <Button
                variant="ghost-danger"
                size="sm"
                disabled={isCanceling}
                onClick={() => setPendingCancel(o)}
              >
                {isCanceling ? "撤单中…" : "撤单"}
              </Button>
            </span>,
          ];
          })}
        />
      </TradingTableSection>

      <CancelOrderConfirmDialog
        order={pendingCancel}
        onConfirm={(o) => {
          setPendingCancel(null);
          void onCancel(o);
        }}
        onCancel={() => setPendingCancel(null)}
      />
    </>
  );
}
