import { useEffect, useMemo, useRef, useState } from "react";
import { Button, Modal, SelectDropdown } from "../ui";
import { fmtFeePair, fmtUsd } from "../../lib/format";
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

function LegAccountSelectCard({
  title,
  exchangeOptions,
  ex,
  onExChange,
  accounts,
  acc,
  onAccChange,
  accObj,
  availUsd,
  disabled = false,
}: {
  title: "A 腿" | "B 腿";
  exchangeOptions: { value: string; label: string }[];
  ex: string;
  onExChange: (v: string) => void;
  accounts: AccountView[];
  acc: string;
  onAccChange: (v: string) => void;
  accObj: AccountView | null;
  availUsd: number | null;
  disabled?: boolean;
}) {
  return (
    <div className="rounded-ds-md border border-ds-line bg-ds-bg-2/40 p-3.5 space-y-2.5 min-w-0">
      <div className="text-[13px] font-semibold text-ds-text-1">{title}</div>
      <div>
        <label className="block text-xs text-ds-text-2 mb-1">交易所</label>
        <SelectDropdown options={exchangeOptions} value={ex} onChange={onExChange} disabled={disabled} />
      </div>
      <div>
        <label className="block text-xs text-ds-text-2 mb-1">账户</label>
        <SelectDropdown
          options={accounts.map((a) => ({ value: a.id, label: a.label }))}
          value={acc}
          onChange={onAccChange}
          placeholder={accounts.length === 0 ? "无可用账户" : "请选择账户"}
          disabled={disabled}
        />
      </div>
      <div className="pt-2 border-t border-ds-line/70 flex items-center justify-between gap-2 text-xs min-w-0">
        <span className="text-ds-text-3 truncate min-w-0">
          可用资金：
          <span className="num text-ds-text-1 font-medium ml-1">
            {availUsd != null ? fmtUsd(availUsd) : "—"}
          </span>
        </span>
        <span className="num text-ds-text-3 whitespace-nowrap shrink-0">
          {fmtFeePair(accObj?.makerFeePct, accObj?.takerFeePct) || "—"}
        </span>
      </div>
    </div>
  );
}

export function NewPairModal({
  open,
  onClose,
  onConfirm,
  saving,
  tradable,
  accounts,
  existingPairs,
}: NewPairModalProps) {
  const [exA, setExA] = useState("");
  const [accA, setAccA] = useState("");
  const [exB, setExB] = useState("");
  const [accB, setAccB] = useState("");
  const [error, setError] = useState<string | null>(null);
  const prevOpenRef = useRef(false);

  // Narrow per-account selectors: avoid 125 Hz full-live-map re-renders.
  const availA = useLiveStore((s) => (accA ? s.live[accA]?.availableUsd ?? null : null));
  const availB = useLiveStore((s) => (accB ? s.live[accB]?.availableUsd ?? null : null));

  // Initialize defaults ONLY on the false -> true open edge so 10s polls never wipe user draft.
  useEffect(() => {
    const wasOpen = prevOpenRef.current;
    prevOpenRef.current = open;
    if (open && !wasOpen) {
      const defaultA = tradable[0]?.id ?? "";
      const defaultB = tradable[1]?.id ?? defaultA;
      setExA(defaultA);
      setExB(defaultB);
      setAccA("");
      setAccB("");
      setError(null);
    }
  }, [open, tradable]);

  // If modal opened before `tradable` finished loading, populate defaults once `tradable` arrives.
  useEffect(() => {
    if (!open || tradable.length === 0) return;
    if (!exA) setExA(tradable[0].id);
    if (!exB) setExB(tradable[1]?.id ?? tradable[0].id);
  }, [open, tradable, exA, exB]);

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

  // Auto-clear selected account if a background poll shows it became occupied or deleted.
  useEffect(() => {
    if (!open) return;
    if (accA && !accountsA.some((a) => a.id === accA)) {
      setAccA("");
    }
    if (accB && !accountsB.some((a) => a.id === accB)) {
      setAccB("");
    }
  }, [open, accA, accB, accountsA, accountsB]);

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
    <Modal
      open={open}
      onClose={() => {
        if (!saving) onClose();
      }}
      title="新建策略（选择 AB 双腿）"
      widthClass="w-[640px]"
      footer={
        <div className="w-full flex items-center justify-between gap-3">
          <div
            className="min-w-0 truncate text-xs text-ds-down"
            role={error ? "alert" : undefined}
            title={error ?? undefined}
          >
            {error ?? ""}
          </div>
          <div className="flex items-center gap-2 shrink-0">
            <Button variant="secondary" onClick={onClose} disabled={saving}>
              取消
            </Button>
            <Button onClick={() => void handleSubmit()} loading={saving}>
              确认
            </Button>
          </div>
        </div>
      }
    >
      <div className="grid grid-cols-2 gap-3.5">
        <LegAccountSelectCard
          title="A 腿"
          exchangeOptions={exchangeOptions}
          ex={exA}
          onExChange={(v) => {
            setExA(v);
            setAccA("");
            setError(null);
          }}
          accounts={accountsA}
          acc={accA}
          onAccChange={(v) => {
            setAccA(v);
            setError(null);
          }}
          accObj={accAObj}
          availUsd={availA}
          disabled={saving}
        />
        <LegAccountSelectCard
          title="B 腿"
          exchangeOptions={exchangeOptions}
          ex={exB}
          onExChange={(v) => {
            setExB(v);
            setAccB("");
            setError(null);
          }}
          accounts={accountsB}
          acc={accB}
          onAccChange={(v) => {
            setAccB(v);
            setError(null);
          }}
          accObj={accBObj}
          availUsd={availB}
          disabled={saving}
        />
      </div>
    </Modal>
  );
}

export default NewPairModal;
