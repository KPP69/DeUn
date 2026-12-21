import { fmtFeePair, fmtUsd } from "../../lib/format";
import type { AccountView } from "../../lib/types";
import { SECTION_CARD_CLS } from "./shared/EditorPrimitives";

type PairLegSummaryStripProps = {
  exAName: string;
  exBName: string;
  accAId: string;
  accBId: string;
  accountA?: AccountView | null;
  accountB?: AccountView | null;
  availA: number | null;
  availB: number | null;
  requiredMarginUsd: number | null;
  maxLeverageA?: number | null;
  maxLeverageB?: number | null;
};

function LegSummaryRow({
  tag,
  exName,
  accLabel,
  avail,
  requiredMarginUsd,
  makerFeePct,
  takerFeePct,
  maxLeverage,
  divider,
}: {
  tag: "A 腿" | "B 腿";
  exName: string;
  accLabel: string;
  avail: number | null;
  requiredMarginUsd: number | null;
  makerFeePct?: number | null;
  takerFeePct?: number | null;
  maxLeverage?: number | null;
  divider?: boolean;
}) {
  const lowBalance =
    avail != null && requiredMarginUsd != null && avail < requiredMarginUsd;
  return (
    <div
      className={`flex items-center justify-between gap-3 text-xs min-w-0 ${
        divider ? "sm:border-l sm:border-ds-line/70 sm:pl-3" : ""
      }`}
    >
      <div className="truncate">
        <span className="text-ds-text-3 mr-1.5">{tag}</span>
        <span className="font-semibold text-ds-text-1">{exName}</span>
        <span className="text-ds-text-2 ml-1.5">{accLabel}</span>
      </div>
      <div className="num flex items-center gap-2.5 shrink-0 text-ds-text-3">
        <span className={lowBalance ? "text-ds-warn font-medium" : "text-ds-text-1"}>
          {avail != null ? fmtUsd(avail) : "—"}
        </span>
        <span>{fmtFeePair(makerFeePct, takerFeePct)}</span>
        {maxLeverage != null && (
          <span className="text-ds-text-2">上限 {maxLeverage}x</span>
        )}
      </div>
    </div>
  );
}

export function PairLegSummaryStrip({
  exAName,
  exBName,
  accAId,
  accBId,
  accountA,
  accountB,
  availA,
  availB,
  requiredMarginUsd,
  maxLeverageA,
  maxLeverageB,
}: PairLegSummaryStripProps) {
  return (
    <div className={`${SECTION_CARD_CLS} grid grid-cols-1 gap-3 sm:grid-cols-2`}>
      <LegSummaryRow
        tag="A 腿"
        exName={exAName}
        accLabel={accountA?.label ?? accAId}
        avail={availA}
        requiredMarginUsd={requiredMarginUsd}
        makerFeePct={accountA?.makerFeePct}
        takerFeePct={accountA?.takerFeePct}
        maxLeverage={maxLeverageA}
      />
      <LegSummaryRow
        tag="B 腿"
        exName={exBName}
        accLabel={accountB?.label ?? accBId}
        avail={availB}
        requiredMarginUsd={requiredMarginUsd}
        makerFeePct={accountB?.makerFeePct}
        takerFeePct={accountB?.takerFeePct}
        maxLeverage={maxLeverageB}
        divider
      />
    </div>
  );
}
