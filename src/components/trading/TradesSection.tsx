import { useMemo } from "react";
import { Badge, DataTable, SymbolLabel } from "../ui";
import { fmtPrice, fmtQty, fmtTimeSmart } from "../../lib/format";
import type { OrderInfo, TradeInfo } from "../../lib/types";
import { originLabel } from "../../hooks/useTradingData";
import { AccountCell } from "./OrdersSection";
import { TradingTableSection } from "./tradingShared";

export default function TradesSection({
  fills,
  records,
  loading,
  error,
  onRetry,
  labelOf,
  venueName,
}: {
  fills: TradeInfo[];
  records: OrderInfo[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
}) {
  const originByOrder = useMemo(() => {
    const map = new Map<string, string>();
    for (const o of records) {
      if (o.orderId) map.set(`${o.accountId}:${o.orderId}`, o.origin);
      if (o.clientOrderId) map.set(`${o.accountId}:${o.clientOrderId}`, o.origin);
    }
    return map;
  }, [records]);
  const sorted = useMemo(
    () => [...fills].sort((a, b) => b.timestamp - a.timestamp),
    [fills],
  );

  return (
    <TradingTableSection
      loading={loading}
      loadingText="加载成交记录…"
      error={error}
      errorPrefix="成交记录加载失败："
      stalePrefix="成交刷新暂时失败（保留上次数据）："
      onRetry={onRetry}
      isEmpty={sorted.length === 0}
      emptyMessage="暂无成交 — 订单成交后，成交明细（含手续费）会显示在这里。"
    >
      <DataTable
        headers={["时间", "账户 · 交易所", "标的", "方向", "数量", "价格", "手续费", "来源"]}
        minWidth={900}
        colWidths={["13%", "22%", "12%", "6%", "10%", "11%", "14%", "12%"]}
        rows={sorted.map((f) => {
          const origin =
            originByOrder.get(`${f.accountId}:${f.orderId}`) ??
            originByOrder.get(`${f.accountId}:${f.clientOrderId}`);
          return [
            <span key="t" className="num whitespace-nowrap">{fmtTimeSmart(f.timestamp)}</span>,
            <AccountCell
              key="a"
              accountId={f.accountId}
              exchangeId={f.exchangeId}
              labelOf={labelOf}
              venueName={venueName}
            />,
            <SymbolLabel key="s" symbol={f.symbol} exchangeId={f.exchangeId} />,
            <span key="d" className="whitespace-nowrap">
              <Badge variant="tag" tone={f.side === "buy" ? "up" : "down"}>{f.side === "buy" ? "买" : "卖"}</Badge>
            </span>,
            <span key="q" className="num font-medium whitespace-nowrap">{fmtQty(f.quantity)}</span>,
            <span key="p" className="num font-medium whitespace-nowrap">{fmtPrice(f.price)}</span>,
            <span key="f" className="num whitespace-nowrap">
              {f.fee != null ? (f.feeCurrency ? `${fmtQty(f.fee)} ${f.feeCurrency}` : fmtQty(f.fee)) : "—"}
            </span>,
            <span key="o" className="block truncate">{origin != null ? originLabel(origin) : "—"}</span>,
          ];
        })}
      />
    </TradingTableSection>
  );
}
