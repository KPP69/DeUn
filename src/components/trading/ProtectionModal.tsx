import React, { useEffect, useState } from "react";
import { Button, Input, Modal, SegmentedControl } from "../ui";
import { fmtPrice, fmtQty } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { api } from "../../lib/tauri";
import type { OrderInfo } from "../../lib/types";
import { protectionFor, validateProtect, type PositionRow } from "../../hooks/useTradingData";
import { pushConsoleLog } from "../../store/useConsoleStore";

/** Minimal TP/SL protection modal with real 市价 / 限价 mode & per-order quantity. */
export default function ProtectionModal({
  target,
  openOrders,
  onClose,
  onSaved,
}: {
  target: PositionRow | null;
  openOrders: OrderInfo[];
  onClose: () => void;
  onSaved: () => void;
}) {
  const [mode, setMode] = useState<"market" | "limit">("market");
  const [tpInput, setTpInput] = useState("");
  const [tpQtyInput, setTpQtyInput] = useState("");
  const [slInput, setSlInput] = useState("");
  const [slQtyInput, setSlQtyInput] = useState("");
  const [tpError, setTpError] = useState<string | undefined>(undefined);
  const [tpQtyError, setTpQtyError] = useState<string | undefined>(undefined);
  const [slError, setSlError] = useState<string | undefined>(undefined);
  const [slQtyError, setSlQtyError] = useState<string | undefined>(undefined);
  const [note, setNote] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!target) return;
    const prot = protectionFor(target.accountId, target.symbol, openOrders, target);
    setMode("market");
    setTpInput(prot.tp != null ? String(prot.tp) : "");
    setSlInput(prot.sl != null ? String(prot.sl) : "");
    setTpQtyInput("");
    setSlQtyInput("");
    setTpError(undefined);
    setTpQtyError(undefined);
    setSlError(undefined);
    setSlQtyError(undefined);
    setNote(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [target]);

  const parseQty = (raw: string, maxQty: number): { val: number; err?: string } => {
    if (raw.trim() === "") return { val: maxQty };
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return { val: maxQty, err: "数量须大于 0" };
    if (n > maxQty) return { val: maxQty, err: `不能超过 ${fmtQty(maxQty)}` };
    return { val: n };
  };

  const save = async () => {
    if (!target) return;
    const maxQty = Math.abs(target.qty);
    const errs = validateProtect(target.side, target.markPrice, tpInput, slInput);
    const tpQ = tpInput.trim() ? parseQty(tpQtyInput, maxQty) : { val: maxQty };
    const slQ = slInput.trim() ? parseQty(slQtyInput, maxQty) : { val: maxQty };
    setTpError(errs.tp);
    setSlError(errs.sl);
    setTpQtyError(tpQ.err);
    setSlQtyError(slQ.err);
    if (errs.tp || errs.sl || tpQ.err || slQ.err) return;

    const tpNum = tpInput.trim() === "" ? null : Number(tpInput);
    const slNum = slInput.trim() === "" ? null : Number(slInput);
    setNote(null);
    setBusy(true);

    const { accountId, symbol, side } = target;
    const closeSide = side === "long" ? "sell" : "buy";
    const isMarket = mode === "market";
    let cancelled = 0;

    try {
      const manual = openOrders.filter(
        (o) =>
          o.accountId === accountId &&
          o.symbol === symbol &&
          o.origin === "manual" &&
          o.triggerPx != null,
      );
      for (const o of manual) {
        await api.cancelOrder(accountId, o.orderId || o.clientOrderId, symbol);
        cancelled++;
      }
      let firstErr: string | null = null;
      for (const [px, qty, tpsl] of [
        [tpNum, tpQ.val, "tp"],
        [slNum, slQ.val, "sl"],
      ] as const) {
        if (px == null) continue;
        const placed = await api.placeOrder({
          accountId,
          symbol,
          side: closeSide,
          orderType: "trigger",
          quantity: qty,
          price: px,
          reduceOnly: true,
          triggerPx: px,
          tpsl,
          isMarket,
          triggerIsMarket: isMarket,
        });
        // H19: backend returns Ok(OrderInfo) with `error` set for `unresolved`
        // trigger orders — surface it and keep the modal open instead of silently closing.
        if (placed.error || placed.status === "unresolved" || placed.status === "rejected" || placed.status === "failed") {
          firstErr = placed.error ?? `保护单状态异常（${placed.status}），请确认持仓保护`;
        }
      }
      if (firstErr) {
        pushConsoleLog("error", "交易", firstErr);
        onSaved();
        if (cancelled > 0) {
          setNote(`已撤 ${cancelled} 笔旧单，新保护单未确认：${firstErr}`);
        } else {
          setNote(firstErr);
        }
        return;
      }
      onSaved();
      onClose();
    } catch (e) {
      pushConsoleLog("error", "交易", e instanceof Error ? e.message : String(e));
      if (cancelled > 0) {
        setNote(`已撤 ${cancelled} 笔旧单，不会自动恢复，可重试`);
      }
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal
      open={target != null}
      title="止盈止损"
      onClose={() => {
        if (!busy) onClose();
      }}
      widthClass="w-[460px]"
      footer={
        <>
          <Button variant="secondary" disabled={busy} onClick={onClose}>
            取消
          </Button>
          <Button variant="primary" loading={busy} onClick={() => void save()}>
            保存
          </Button>
        </>
      }
    >
      {target && (
        <div className="space-y-4 pb-1">
          <div className="flex items-center justify-between gap-2">
            <span className="text-base font-semibold text-ds-text-1 num">
              {displaySymbol(target.symbol)}
            </span>
            <SegmentedControl
              ariaLabel="触发方式"
              options={[
                { value: "market", label: "市价" },
                { value: "limit", label: "限价" },
              ]}
              value={mode}
              onChange={(v) => setMode(v as "market" | "limit")}
            />
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2 border border-ds-line px-3 py-2 flex items-center justify-between gap-3 text-xs text-ds-text-2">
            <span>
              开仓价 <span className="num text-ds-text-1 font-medium">{fmtPrice(target.entryPrice)}</span>
            </span>
            <span>
              标记价 <span className="num text-ds-text-1 font-medium">{fmtPrice(target.markPrice)}</span>
            </span>
            <span>
              持仓量 <span className="num text-ds-text-1 font-medium">{fmtQty(Math.abs(target.qty))}</span>
            </span>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">止盈价</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder="止盈价格"
                value={tpInput}
                disabled={busy}
                error={tpError}
                onChange={(e) => setTpInput(e.target.value)}
              />
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">数量</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder="默认全部"
                value={tpQtyInput}
                disabled={busy}
                error={tpQtyError}
                onChange={(e) => setTpQtyInput(e.target.value)}
              />
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">止损价</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder="止损价格"
                value={slInput}
                disabled={busy}
                error={slError}
                onChange={(e) => setSlInput(e.target.value)}
              />
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">数量</label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder="默认全部"
                value={slQtyInput}
                disabled={busy}
                error={slQtyError}
                onChange={(e) => setSlQtyInput(e.target.value)}
              />
            </div>
          </div>

          {note && <div className="text-xs text-ds-down">{note}</div>}
        </div>
      )}
    </Modal>
  );
}
