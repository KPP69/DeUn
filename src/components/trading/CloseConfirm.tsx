import React, { useEffect, useState } from "react";
import { ConfirmDialog, Input } from "../ui";
import { fmtPrice, fmtQty } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { api } from "../../lib/tauri";
import { bookFresh, closePrice, type CloseTarget } from "../../hooks/useTradingData";
import { useLiveStore } from "../../store/useLiveStore";
import { pushConsoleLog } from "../../store/useConsoleStore";

/** Compute clamped fractional close quantity so 100% never rounds above `qty`. */
export function computeCloseFractionQty(qty: number, pct: number): number {
  if (pct >= 1) return qty;
  return Math.min(qty, Number((qty * pct).toPrecision(8)));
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

  useEffect(() => {
    if (!target) return;
    setQtyInput("");
    setQtyError(undefined);
  }, [target]);

  const confirm = async () => {
    if (!target || closing) return;
    const qty = qtyInput.trim() === "" ? target.qty : Number(qtyInput);
    if (!Number.isFinite(qty) || qty <= 0) {
      setQtyError("平仓数量必须大于 0");
      return;
    }
    if (qty > target.qty) {
      setQtyError(`不能超过持仓 ${fmtQty(target.qty)}`);
      return;
    }
    setQtyError(undefined);

    const freshBook = useLiveStore.getState().books[`${target.adapterId}:${target.symbol}`];
    const livePx = bookFresh(freshBook) ? closePrice(target, freshBook) : null;
    if (livePx == null) {
      pushConsoleLog("error", "交易", "盘口已过期，请关闭后重试");
      onClose();
      return;
    }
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
      if (info.error) pushConsoleLog("error", "交易", info.error);
      onClose();
      onSuccess();
    } catch (e) {
      pushConsoleLog("error", "交易", e instanceof Error ? e.message : String(e));
      onClose();
    } finally {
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
                持仓 {fmtQty(target.qty)} · IOC {fmtPrice(target.price)}
              </span>
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">平仓数量</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder={`默认全部 (${fmtQty(target.qty)})`}
                value={qtyInput}
                disabled={closing}
                error={qtyError}
                onChange={(e) => setQtyInput(e.target.value)}
              />
              <div className="mt-2 grid grid-cols-4 gap-1.5">
                {[0.25, 0.5, 0.75, 1].map((pct) => (
                  <button
                    key={pct}
                    type="button"
                    disabled={closing}
                    onClick={() => {
                      const v = computeCloseFractionQty(target.qty, pct);
                      setQtyInput(String(v));
                      setQtyError(undefined);
                    }}
                    className="h-6 rounded-ds-xs border border-ds-control-line bg-ds-panel-2 text-xs num text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring disabled:opacity-50"
                  >
                    {pct * 100}%
                  </button>
                ))}
              </div>
            </div>
          </div>
        )
      }
      onConfirm={() => void confirm()}
      onCancel={() => {
        if (!closing) onClose();
      }}
    />
  );
}
