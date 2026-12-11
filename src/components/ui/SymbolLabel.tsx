import React from "react";
import { splitSymbol } from "../../lib/symbol";

/**
 * Uniform symbol display across all 6 venues:
 * primary base symbol + muted settlement/quote tag (e.g. `NVDA` `USDT`).
 */
export default function SymbolLabel({
  symbol,
  exchangeId,
  settlementCurrency,
  showQuote = true,
  className = "",
}: {
  symbol: string;
  exchangeId?: string;
  settlementCurrency?: string | null;
  showQuote?: boolean;
  className?: string;
}) {
  const { base, quote } = splitSymbol(symbol, { exchangeId, settlementCurrency });
  return (
    <span className={`inline-flex items-baseline gap-1 whitespace-nowrap ${className}`}>
      <span className="num font-medium text-ds-text-1">{base}</span>
      {showQuote && quote && (
        <span className="text-[10.5px] font-medium tracking-[0.02em] text-ds-text-3">
          {quote}
        </span>
      )}
    </span>
  );
}
