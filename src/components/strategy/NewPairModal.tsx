import { useEffect, useMemo, useState } from "react";
import { Button, Modal, SelectDropdown } from "../ui";
import { fmtUsd } from "../../lib/format";
import type { AccountView, LegRef, StrategyPairView, VenueSchema } from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";

type NewPairModalProps = {
  open: boolean;
  onClose: () => void;
  onConfirm: (legA: LegRef, legB: LegRef) => Promise<boolean>;
  saving: boolean;
  tradable: VenueSchema[];
  accounts: AccountView[];
  existingPairs: StrategyPairView[];
};

export default function NewPairModal({
  open,
  onClose,
  onConfirm,
  saving,
  tradable,
  accounts,
  existingPairs,
}: NewPairModalProps) {
  const live = useLiveStore((s) => s.live);
  const [exA, setExA] = useState("");
  const [accA, setAccA] = useState("");
  const [exB, setExB] = useState("");
  const [accB, setAccB] = useState("");
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    const defaultA = tradable[0]?.id ?? "";
    const defaultB = tradable[1]?.id ?? defaultA;
    setExA(defaultA);
    setExB(defaultB);
    setAccA("");
    setAccB("");
    setError(null);
  }, [open, tradable]);

  const usedAccountIds = useMemo(() => {
    const used = new Set<string>();
    for (const p of existingPairs) {
      if (p.legA.accountId) used.add(p.legA.accountId);
      if (p.legB.accountId) used.add(p.legB.accountId);
    }
    return used;
  }, [existingPairs]);

  const exchangeOptions = useMemo(
    () => tradable.map((v) => ({ value: v.id, label: v.name })),
    [tradable],
  );

  const accountsA = useMemo(
    () =>
      accounts.filter(
        (a) => a.exchangeId === exA && !usedAccountIds.has(a.id) && a.id !== accB,
      ),
    [accounts, exA, usedAccountIds, accB],
  );
  const accountsB = useMemo(
    () =>
      accounts.filter(
        (a) => a.exchangeId === exB && !usedAccountIds.has(a.id) && a.id !== accA,
      ),
    [accounts, exB, usedAccountIds, accA],
  );

  const accAObj = accounts.find((a) => a.id === accA) ?? null;
  const accBObj = accounts.find((a) => a.id === accB) ?? null;

  const handleSubmit = async () => {
    if (!exA || !accA) {
      setError("请选择 A 腿交易所和账户。");
      return;
    }
    if (!exB || !accB) {
      setError("请选择 B 腿交易所和账户。");
      return;
    }
    if (accA === accB) {
      setError("A / B 腿不能使用同一个账户。");
      return;
    }
    setError(null);
    const ok = await onConfirm(
      { exchangeId: exA, accountId: accA, symbol: "" },
      { exchangeId: exB, accountId: accB, symbol: "" },
    );
    if (ok) onClose();
  };

  return (
    <Modal open={open} onClose={onClose} title="新建策略（选择 AB 双腿）" widthClass="max-w-2xl">
      <div className="space-y-4">
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="rounded-ds-md border border-ds-line bg-ds-bg-2/40 p-3.5 space-y-2.5">
            <div className="text-[13px] font-semibold text-ds-text-1">A 腿</div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">交易所</label>
              <SelectDropdown
                options={exchangeOptions}
                value={exA}
                onChange={(v) => {
                  setExA(v);
                  setAccA("");
                }}
              />
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">账户</label>
              <SelectDropdown
                options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                value={accA}
                onChange={setAccA}
                placeholder={accountsA.length === 0 ? "无可用账户" : "请选择账户"}
              />
            </div>
            <div className="pt-2 border-t border-ds-line/70 flex items-center justify-between text-xs">
              <span className="text-ds-text-3">
                可用资金：
                <span className="num text-ds-text-1 ml-1">
                  {accA && live[accA]?.availableUsd != null ? fmtUsd(live[accA].availableUsd!) : "—"}
                </span>
              </span>
              <span className="num text-ds-text-3">
                {accAObj
                  ? `${(accAObj.makerFeePct * 100).toFixed(1)}/${(accAObj.takerFeePct * 100).toFixed(1)} bps`
                  : "—"}
              </span>
            </div>
          </div>

          <div className="rounded-ds-md border border-ds-line bg-ds-bg-2/40 p-3.5 space-y-2.5">
            <div className="text-[13px] font-semibold text-ds-text-1">B 腿</div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">交易所</label>
              <SelectDropdown
                options={exchangeOptions}
                value={exB}
                onChange={(v) => {
                  setExB(v);
                  setAccB("");
                }}
              />
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">账户</label>
              <SelectDropdown
                options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                value={accB}
                onChange={setAccB}
                placeholder={accountsB.length === 0 ? "无可用账户" : "请选择账户"}
              />
            </div>
            <div className="pt-2 border-t border-ds-line/70 flex items-center justify-between text-xs">
              <span className="text-ds-text-3">
                可用资金：
                <span className="num text-ds-text-1 ml-1">
                  {accB && live[accB]?.availableUsd != null ? fmtUsd(live[accB].availableUsd!) : "—"}
                </span>
              </span>
              <span className="num text-ds-text-3">
                {accBObj
                  ? `${(accBObj.makerFeePct * 100).toFixed(1)}/${(accBObj.takerFeePct * 100).toFixed(1)} bps`
                  : "—"}
              </span>
            </div>
          </div>
        </div>

        {error && (
          <div className="rounded-ds-sm border border-ds-down/40 bg-ds-panel-2 px-3 py-2 text-xs text-ds-down">
            {error}
          </div>
        )}

        <div className="flex items-center justify-end gap-2 pt-1">
          <Button variant="secondary" onClick={onClose} disabled={saving}>
            取消
          </Button>
          <Button onClick={() => void handleSubmit()} loading={saving}>
            确认
          </Button>
        </div>
      </div>
    </Modal>
  );
}
