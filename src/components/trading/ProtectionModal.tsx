import { useEffect, useRef, useState } from "react";
import { Button, Input, Modal, SegmentedControl } from "../ui";
import { fmtPrice, fmtQty } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { api } from "../../lib/tauri";
import type { OrderInfo } from "../../lib/types";
import {
  isTriggerOrder,
  protectionFor,
  tpslLabel,
  validateProtect,
  type PositionRow,
} from "../../hooks/useTradingData";
import { toast } from "../../store/useToastStore";
import { useLiveStore } from "../../store/useLiveStore";
import { useVenueStore } from "../../store/useVenueStore";

/** Parse and validate an optional TP/SL quantity against the position's max size. */
export function matchLivePosition<T extends { symbol: string; side: string }>(
  positions: readonly T[] | undefined,
  target: { symbol: string; side: string } | null | undefined,
): T | undefined {
  if (!positions || !target) return undefined;
  const sym = target.symbol.toUpperCase();
  return positions.find((p) => p.symbol.toUpperCase() === sym && p.side === target.side);
}

export function nonAtomicTpslEntries(
  slNum: number | null,
  slQty: number,
  tpNum: number | null,
  tpQty: number,
): readonly (readonly [number | null, number, "sl" | "tp"])[] {
  return [
    [slNum, slQty, "sl"],
    [tpNum, tpQty, "tp"],
  ] as const;
}

export function parseQty(raw: string, maxQty: number): { val: number; err?: string } {
  if (raw.trim() === "") return { val: maxQty };
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) return { val: maxQty, err: "数量须大于 0" };
  if (n > maxQty) return { val: maxQty, err: `不能超过 ${fmtQty(maxQty)}` };
  return { val: n };
}

/** Partition existing trigger orders on (accountId, symbol) into replaceable manual/external orders and skipped `protect:*` orders. */
export function selectReplaceableProtectionOrders(
  accountId: string,
  symbol: string,
  openOrders: readonly OrderInfo[],
  positionSide?: string,
): { replaceable: OrderInfo[]; skippedProtected: OrderInfo[] } {
  const symUpper = symbol.toUpperCase();
  const closeSide =
    positionSide === "long" ? "sell" : positionSide === "short" ? "buy" : null;
  const replaceable: OrderInfo[] = [];
  const skippedProtected: OrderInfo[] = [];
  for (const o of openOrders) {
    if (
      o.accountId !== accountId ||
      o.symbol.toUpperCase() !== symUpper ||
      (closeSide != null && o.side !== closeSide) ||
      !isTriggerOrder(o)
    )
      continue;
    if (o.origin === "manual" || o.origin === "external") {
      replaceable.push(o);
    } else {
      skippedProtected.push(o);
    }
  }
  return { replaceable, skippedProtected };
}

/** True only when a cancel response confirms the old order is no longer active. */
export function isCancelConfirmed(info: Pick<OrderInfo, "error" | "status">): boolean {
  return (
    !info.error &&
    (info.status === "canceled" || info.status === "filled" || info.status === "expired")
  );
}

/** True only when a placed protection order is confirmed active or filled (positive allowlist). */
export function isProtectOrderAccepted(info: Pick<OrderInfo, "error" | "status">): boolean {
  return (
    !info.error &&
    (info.status === "open" ||
      info.status === "submitted" ||
      info.status === "pending" ||
      info.status === "partially_filled" ||
      info.status === "filled")
  );
}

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
  onSaved: () => void | Promise<void>;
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
  const busyRef = useRef(false);
  const venueSchemas = useVenueStore((s) => s.schemas);
  const venueCaps =
    target == null
      ? undefined
      : venueSchemas?.find((v) => v.id === target.adapterId)?.capabilities;
  const supportsLimitTrigger = venueCaps?.triggerLimitOrders ?? true;
  const atomicTpslPair = venueCaps?.atomicTpslPair ?? false;
  const liveAccount = useLiveStore((s) => (target ? s.live[target.accountId] : undefined));
  const livePosition = matchLivePosition(liveAccount?.positions, target);
  const liveQty = !target
    ? 0
    : livePosition
      ? Math.abs(livePosition.qty)
      : liveAccount
        ? 0
        : Math.abs(target.qty);
  const liveMarkPrice =
    livePosition && livePosition.markPrice > 0 ? livePosition.markPrice : (target?.markPrice ?? 0);

  const openOrdersRef = useRef(openOrders);
  openOrdersRef.current = openOrders;

  useEffect(() => {
    if (!target) return;
    // Only pre-fill editable manual/external trigger orders so strategy-managed
    // `protect:*` orders are never duplicated as manual orders on Save.
    const { replaceable } = selectReplaceableProtectionOrders(
      target.accountId,
      target.symbol,
      openOrdersRef.current,
      target.side,
    );
    const prot = protectionFor(target.accountId, target.symbol, replaceable, target);
    const acctLive = useLiveStore.getState().live[target.accountId];
    const currentPos = matchLivePosition(acctLive?.positions, target);
    const posQty = currentPos ? Math.abs(currentPos.qty) : acctLive ? 0 : Math.abs(target.qty);
    let tpOrderQty: number | undefined;
    let slOrderQty: number | undefined;
    for (const o of replaceable) {
      if (o.status === "unresolved" || o.status === "pending") continue;
      const lbl = tpslLabel(o, target);
      if (lbl === "tp" && o.quantity > 0) tpOrderQty = o.quantity;
      if (lbl === "sl" && o.quantity > 0) slOrderQty = o.quantity;
    }
    setMode("market");
    setTpInput(prot.tp != null ? String(prot.tp) : "");
    setSlInput(prot.sl != null ? String(prot.sl) : "");
    setTpQtyInput(
      tpOrderQty != null && posQty > 0 && tpOrderQty < posQty - 1e-9 ? String(tpOrderQty) : "",
    );
    setSlQtyInput(
      slOrderQty != null && posQty > 0 && slOrderQty < posQty - 1e-9 ? String(slOrderQty) : "",
    );
    setTpError(undefined);
    setTpQtyError(undefined);
    setSlError(undefined);
    setSlQtyError(undefined);
    setNote(null);
  }, [target]);

  const save = async () => {
    if (!target || busy || busyRef.current) return;
    const acctLive = useLiveStore.getState().live[target.accountId];
    const currentPos = matchLivePosition(acctLive?.positions, target);
    const maxQty = currentPos ? Math.abs(currentPos.qty) : acctLive ? 0 : Math.abs(target.qty);
    if (maxQty <= 0) {
      toast.error("该持仓已平仓，无需设置止盈止损");
      onClose();
      return;
    }
    const currentMarkPrice =
      currentPos && currentPos.markPrice > 0 ? currentPos.markPrice : target.markPrice;
    const errs = validateProtect(target.side, currentMarkPrice, tpInput, slInput);
    const tpQ =
      !atomicTpslPair && tpInput.trim() ? parseQty(tpQtyInput, maxQty) : { val: maxQty };
    const slQ =
      !atomicTpslPair && slInput.trim() ? parseQty(slQtyInput, maxQty) : { val: maxQty };
    setTpError(errs.tp);
    setSlError(errs.sl);
    setTpQtyError(tpQ.err);
    setSlQtyError(slQ.err);
    if (errs.tp || errs.sl || tpQ.err || slQ.err) return;

    const tpNum = tpInput.trim() === "" ? null : Number(tpInput);
    const slNum = slInput.trim() === "" ? null : Number(slInput);
    setNote(null);
    busyRef.current = true;
    setBusy(true);

    const { accountId, symbol, side } = target;
    const closeSide = side === "long" ? "sell" : "buy";
    const isMarket = !supportsLimitTrigger || mode === "market";
    let cancelled = 0;

    try {
      const { replaceable } = selectReplaceableProtectionOrders(
        accountId,
        symbol,
        openOrdersRef.current,
        side,
      );
      let firstErr: string | null = null;
      if (atomicTpslPair) {
        for (const o of replaceable) {
          let res;
          try {
            res = await api.cancelOrder(accountId, o.orderId || o.clientOrderId, symbol);
          } catch (cancelErr) {
            const rawErr = cancelErr instanceof Error ? cancelErr.message : String(cancelErr);
            const reason = `撤销旧保护单异常，已中止替换保护单：${rawErr}`;
            toast.error(reason);
            await Promise.resolve(onSaved());
            setNote(
              cancelled > 0
                ? `已撤 ${cancelled} 笔旧单，后续撤单异常，已中止下新单：${rawErr}`
                : reason,
            );
            return;
          }
          if (!isCancelConfirmed(res)) {
            const reason = res.error ?? `撤单未确认（状态：${res.status}），已中止替换保护单`;
            toast.error(reason);
            await Promise.resolve(onSaved());
            setNote(
              cancelled > 0
                ? `已撤 ${cancelled} 笔旧单，后续撤单未确认，已中止下新单：${reason}`
                : reason,
            );
            return;
          }
          cancelled++;
        }
        if (tpNum != null && slNum != null) {
          const placedList = await api.placeTpslPair(
            {
              accountId,
              symbol,
              side: closeSide,
              orderType: "trigger",
              quantity: maxQty,
              price: slNum,
              reduceOnly: true,
              triggerPx: slNum,
              tpsl: "sl",
              isMarket,
              triggerIsMarket: isMarket,
            },
            {
              accountId,
              symbol,
              side: closeSide,
              orderType: "trigger",
              quantity: maxQty,
              price: tpNum,
              reduceOnly: true,
              triggerPx: tpNum,
              tpsl: "tp",
              isMarket,
              triggerIsMarket: isMarket,
            },
          );
          for (const placed of placedList) {
            if (!isProtectOrderAccepted(placed)) {
              if (!firstErr) {
                firstErr = placed.error ?? `保护单状态异常（${placed.status}），请确认持仓保护`;
              }
            }
          }
        } else if (tpNum != null || slNum != null) {
          const tpsl = slNum != null ? "sl" : "tp";
          const px = slNum != null ? slNum : tpNum!;
          const placed = await api.placeOrder({
            accountId,
            symbol,
            side: closeSide,
            orderType: "trigger",
            quantity: maxQty,
            price: px,
            reduceOnly: true,
            triggerPx: px,
            tpsl,
            isMarket,
            triggerIsMarket: isMarket,
          });
          if (!isProtectOrderAccepted(placed)) {
            firstErr = placed.error ?? `保护单状态异常（${placed.status}），请确认持仓保护`;
          }
        }
      } else {
        // Non-atomic venues: place replacement SL/TP FIRST inside per-order try/catch
        // so a TP failure never skips SL, and only cancel superseded orders for legs
        // whose replacement succeeded (or that the user explicitly cleared).
        const legOk: Record<"tp" | "sl", boolean> = {
          tp: tpNum == null,
          sl: slNum == null,
        };
        for (const [px, qty, tpsl] of nonAtomicTpslEntries(slNum, slQ.val, tpNum, tpQ.val)) {
          if (px == null) continue;
          try {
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
            if (!isProtectOrderAccepted(placed)) {
              if (!firstErr) {
                firstErr = placed.error ?? `保护单状态异常（${placed.status}），请确认持仓保护`;
              }
            } else {
              legOk[tpsl] = true;
            }
          } catch (e) {
            if (!firstErr) {
              firstErr = e instanceof Error ? e.message : String(e);
            }
          }
        }
        for (const o of replaceable) {
          const inferred = tpslLabel(o, target);
          const allowCancel =
            inferred === "tp" ? legOk.tp : inferred === "sl" ? legOk.sl : legOk.tp && legOk.sl;
          if (!allowCancel) continue;
          try {
            const res = await api.cancelOrder(accountId, o.orderId || o.clientOrderId, symbol);
            if (!isCancelConfirmed(res)) {
              const reason = res.error ?? `旧保护单撤单未确认（状态：${res.status}）`;
              if (!firstErr) firstErr = reason;
            } else {
              cancelled++;
            }
          } catch (e) {
            if (!firstErr) {
              firstErr = e instanceof Error ? e.message : String(e);
            }
          }
        }
      }
      if (firstErr) {
        const msg =
          cancelled > 0 && atomicTpslPair
            ? `旧保护单已撤销（${cancelled} 笔），新保护单设置失败，持仓当前无保护，请立即重设：${firstErr}`
            : firstErr;
        toast.error(msg);
        await Promise.resolve(onSaved());
        if (cancelled > 0) {
          setNote(
            atomicTpslPair
              ? `已撤 ${cancelled} 笔旧单，新保护单失败，请立即重设：${firstErr}`
              : `已撤 ${cancelled} 笔旧单，存在未确认保护单：${firstErr}`,
          );
        } else {
          setNote(firstErr);
        }
        return;
      }
      await Promise.resolve(onSaved());
      onClose();
    } catch (e) {
      const raw = e instanceof Error ? e.message : String(e);
      if (cancelled > 0 && atomicTpslPair) {
        toast.error(
          `旧保护单已撤销（${cancelled} 笔），新保护单设置失败，持仓当前无保护，请立即重设：${raw}`,
        );
        await Promise.resolve(onSaved());
        setNote(`已撤 ${cancelled} 笔旧单，不会自动恢复，请立即重设：${raw}`);
      } else {
        toast.error(raw);
        if (cancelled > 0) {
          await Promise.resolve(onSaved());
          setNote(`已撤 ${cancelled} 笔旧单，不会自动恢复，可重试`);
        }
      }
    } finally {
      busyRef.current = false;
      setBusy(false);
    }
  };

  const { skippedProtected } = target
    ? selectReplaceableProtectionOrders(target.accountId, target.symbol, openOrders, target.side)
    : { skippedProtected: [] };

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
            {supportsLimitTrigger && (
              <SegmentedControl
                ariaLabel="触发方式"
                options={[
                  { value: "market", label: "市价" },
                  { value: "limit", label: "限价" },
                ]}
                value={mode}
                onChange={(v) => setMode(v as "market" | "limit")}
              />
            )}
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2 border border-ds-line px-3 py-2 flex items-center justify-between gap-3 text-xs text-ds-text-2">
            <span>
              开仓价 <span className="num text-ds-text-1 font-medium">{fmtPrice(target.entryPrice)}</span>
            </span>
            <span>
              标记价 <span className="num text-ds-text-1 font-medium">{fmtPrice(liveMarkPrice)}</span>
            </span>
            <span>
              持仓量 <span className="num text-ds-text-1 font-medium">{fmtQty(liveQty)}</span>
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
              <label className="block text-xs text-ds-text-2 mb-1">
                {atomicTpslPair ? "数量（整仓）" : "数量"}
              </label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder={atomicTpslPair ? "仅支持整仓" : "默认全部"}
                value={atomicTpslPair ? "" : tpQtyInput}
                disabled={busy || atomicTpslPair}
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
              <label className="block text-xs text-ds-text-2 mb-1">
                {atomicTpslPair ? "数量（整仓）" : "数量"}
              </label>
              <Input
                type="number"
                inputMode="decimal"
                placeholder={atomicTpslPair ? "仅支持整仓" : "默认全部"}
                value={atomicTpslPair ? "" : slQtyInput}
                disabled={busy || atomicTpslPair}
                error={slQtyError}
                onChange={(e) => setSlQtyInput(e.target.value)}
              />
            </div>
          </div>

          {skippedProtected.length > 0 && (
            <div className="text-xs text-ds-warn">
              当前有 {skippedProtected.length} 笔策略自动保护单，保存手动止盈止损时不会自动撤销它们。
            </div>
          )}

          {note && <div className="text-xs text-ds-down">{note}</div>}
        </div>
      )}
    </Modal>
  );
}
