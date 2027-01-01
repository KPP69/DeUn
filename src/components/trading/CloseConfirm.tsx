import { useEffect, useRef, useState } from "react";
import { ConfirmDialog, Input, UnstyledButton } from "../ui";
import { fmtPrice, fmtQty } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { api } from "../../lib/tauri";
import type { OrderInfo } from "../../lib/types";
import { bookFresh, closePrice, type CloseTarget } from "../../hooks/useTradingData";
import { useLiveStore } from "../../store/useLiveStore";
import { matchLivePosition } from "./ProtectionModal";
import { toast } from "../../store/useToastStore";

/** Compute clamped fractional close quantity so 100% never rounds above `qty`. */
export function computeCloseFractionQty(qty: number, pct: number): number {
  if (pct >= 1) return qty;
  return Math.min(qty, Number((qty * pct).toPrecision(8)));
}

export type CloseOutcome =
  | { kind: "ok" }
  | { kind: "warn"; message: string }
  | { kind: "error"; message: string };

/** Classify an IOC close order result: error on failure/unresolved, warn on 0-fill or partial fill, silent on full fill. */
export function classifyCloseOutcome(
  info: Pick<OrderInfo, "error" | "status" | "filledQuantity" | "quantity">,
  requestedQty: number,
): CloseOutcome {
  if (info.error) {
    return { kind: "error", message: info.error };
  }
  if (
    info.status === "unresolved" ||
    info.status === "rejected" ||
    info.status === "failed"
  ) {
    return {
      kind: "error",
      message: `平仓未确认（状态：${info.status}），请核对持仓`,
    };
  }
  const filled = Number.isFinite(info.filledQuantity) ? info.filledQuantity : 0;
  const target =
    Number.isFinite(requestedQty) && requestedQty > 0 ? requestedQty : info.quantity;
  if (filled <= 0) {
    if (
      info.status === "pending" ||
      info.status === "submitted" ||
      info.status === "open" ||
      info.status === "partially_filled"
    ) {
      return {
        kind: "warn",
        message: `平仓委托尚未确认终态（状态：${info.status}），请核对持仓与委托记录`,
      };
    }
    return {
      kind: "warn",
      message: "平仓未成交（IOC 已撤单），请稍后重试",
    };
  }
  if (target > 0 && filled + Math.max(1e-12, target * 1e-9) < target) {
    return {
      kind: "warn",
      message: `平仓部分成交（${fmtQty(filled)} / ${fmtQty(target)}），请核对剩余持仓`,
    };
  }
  return { kind: "ok" };
}

/** Close / partial-reduce confirmation (20 bps IOC reduce-only). */
export default function CloseConfirm({
  target,
  onClose,
  onSuccess,
}: {
  target: CloseTarget | null;
  onClose: () => void;
  onSuccess: () => void;
}) {
  const [qtyInput, setQtyInput] = useState("");
  const [qtyError, setQtyError] = useState<string | undefined>(undefined);
  const [closing, setClosing] = useState(false);
  const closingRef = useRef(false);

  const liveBook = useLiveStore((s) =>
    target ? s.books[`${target.adapterId}:${target.symbol}`] : undefined,
  );
  const liveAccount = useLiveStore((s) => (target ? s.live[target.accountId] : undefined));
  const livePosition = matchLivePosition(liveAccount?.positions, target);
  const liveQty = !target
    ? 0
    : livePosition
      ? Math.abs(livePosition.qty)
      : liveAccount
        ? 0
        : target.qty;
  const displayPx =
    target && bookFresh(liveBook) ? (closePrice(target, liveBook) ?? target.price) : target?.price;

  useEffect(() => {
    if (!target) return;
    setQtyInput("");
    setQtyError(undefined);
  }, [target]);

  const confirm = async () => {
    if (!target || closing || closingRef.current) return;
    const acctLive = useLiveStore.getState().live[target.accountId];
    const currentPos = matchLivePosition(acctLive?.positions, target);
    const maxQty = currentPos ? Math.abs(currentPos.qty) : acctLive ? 0 : target.qty;
    if (maxQty <= 0) {
      toast.error("该持仓已平仓，无需重复下单");
      onClose();
      return;
    }
    const qty = qtyInput.trim() === "" ? maxQty : Number(qtyInput);
    if (!Number.isFinite(qty) || qty <= 0) {
      setQtyError("平仓数量必须大于 0");
      return;
    }
    if (qty > maxQty) {
      setQtyError(`不能超过持仓 ${fmtQty(maxQty)}`);
      return;
    }
    setQtyError(undefined);

    const freshBook = useLiveStore.getState().books[`${target.adapterId}:${target.symbol}`];
    const livePx = bookFresh(freshBook) ? closePrice(target, freshBook) : null;
    if (livePx == null) {
      toast.error("盘口已过期，请关闭后重试");
      onClose();
      return;
    }
    closingRef.current = true;
    setClosing(true);
    try {
      const info = await api.placeOrder({
        accountId: target.accountId,
        symbol: target.symbol,
        side: target.side === "long" ? "sell" : "buy",
        orderType: "ioc",
        quantity: qty,
        price: livePx,
        reduceOnly: true,
      });
      const outcome = classifyCloseOutcome(info, qty);
      if (outcome.kind === "error") toast.error(outcome.message);
      else if (outcome.kind === "warn") toast.warn(outcome.message);
      onClose();
      onSuccess();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      onClose();
    } finally {
      closingRef.current = false;
      setClosing(false);
    }
  };

  return (
    <ConfirmDialog
      open={target != null}
      title="确认平仓"
      confirmText={closing ? "下单中…" : "确认平仓"}
      message={
        target && (
          <div className="space-y-3">
            <div className="flex items-center justify-between text-[13px]">
              <span className="text-ds-text-1 font-medium num">
                {displaySymbol(target.symbol)} · {target.side === "long" ? "平多" : "平空"}
              </span>
              <span className="num text-ds-text-2">
                持仓 {fmtQty(liveQty)} · IOC {fmtPrice(displayPx ?? target.price)}
              </span>
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">平仓数量</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder={`默认全部 (${fmtQty(liveQty)})`}
                value={qtyInput}
                disabled={closing}
                error={qtyError}
                onChange={(e) => {
                  setQtyInput(e.target.value);
                  setQtyError(undefined);
                }}
              />
              <div className="mt-2 grid grid-cols-4 gap-1.5">
                {[0.25, 0.5, 0.75, 1].map((pct) => (
                  <UnstyledButton
                    key={pct}
                    disabled={closing}
                    onClick={() => {
                      const v = computeCloseFractionQty(liveQty, pct);
                      setQtyInput(String(v));
                      setQtyError(undefined);
                    }}
                    className="h-6 rounded-ds-xs border border-ds-control-line bg-ds-panel-2 text-xs num text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring disabled:opacity-50"
                  >
                    {pct * 100}%
                  </UnstyledButton>
                ))}
              </div>
            </div>
          </div>
        )
      }
      onConfirm={confirm}
      onCancel={() => {
        if (!closing) onClose();
      }}
    />
  );
}
