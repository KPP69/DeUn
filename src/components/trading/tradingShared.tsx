import type { ReactNode } from "react";
import { ConfirmDialog, EmptyState } from "../ui";
import StalePollBanner from "../ui/StalePollBanner";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty } from "../../lib/format";
import type { OrderInfo } from "../../lib/types";
import { originLabel } from "../../hooks/useTradingData";

export function TradingTableSection({
  loading,
  loadingText,
  error,
  errorPrefix,
  stalePrefix,
  onRetry,
  isEmpty,
  emptyMessage,
  children,
}: {
  loading: boolean;
  loadingText: string;
  error: string | null;
  errorPrefix: string;
  stalePrefix: string;
  onRetry: () => void;
  isEmpty: boolean;
  emptyMessage: string;
  children: ReactNode;
}) {
  if (loading) {
    return <PageState loading loadingText={loadingText} />;
  }
  if (error && isEmpty) {
    return <PageState error={`${errorPrefix}${error}`} onRetry={onRetry} />;
  }
  return (
    <div>
      {error && <StalePollBanner error={error} onRetry={onRetry} prefix={stalePrefix} />}
      {isEmpty ? <EmptyState>{emptyMessage}</EmptyState> : children}
    </div>
  );
}

export function CancelOrderConfirmDialog({
  order,
  variant = "order",
  onConfirm,
  onCancel,
}: {
  order: OrderInfo | null;
  variant?: "order" | "trigger";
  onConfirm: (order: OrderInfo) => void;
  onCancel: () => void;
}) {
  const isProtected =
    order != null &&
    (order.origin.startsWith("strategy:") ||
      order.origin.startsWith("protect:") ||
      order.origin.startsWith("rescue:"));

  return (
    <ConfirmDialog
      open={order != null}
      title="确认撤单"
      confirmText="确认撤单"
      message={
        order && (
          <div className="space-y-1 text-[13px]">
            {variant === "trigger" ? (
              <div>
                {displaySymbol(order.symbol)} · 触发价 {fmtPrice(order.triggerPx)}
              </div>
            ) : (
              <div>
                {displaySymbol(order.symbol)} · {order.side === "buy" ? "买入" : "卖出"}{" "}
                {fmtQty(order.quantity)}
                {order.price != null ? ` @ ${fmtPrice(order.price)}` : ""}
              </div>
            )}
            {isProtected && (
              <div className="text-ds-warn text-xs">
                这笔单由{originLabel(order.origin)}挂出，撤单会影响策略或持仓保护。
              </div>
            )}
          </div>
        )
      }
      onConfirm={() => {
        if (order) {
          onConfirm(order);
        }
      }}
      onCancel={onCancel}
    />
  );
}
