/**
 * Display-only symbol formatting.
 *
 * Raw wire symbols stay untouched for requests, lookups, and store keys
 * (e.g. `io:SNDK`, `NVDA-USD`, `NVDA-USD.P`, `NVDAUSDT`, `NVDAUSD1`). These
 * helpers parse them into a clean base symbol + settlement/quote tag for display.
 */

const DEFAULT_QUOTE_BY_VENUE: Record<string, string> = {
  hyperliquid: "USDC",
  entropy: "USDC",
  lighter: "USDC",
  lighter_robinhood: "USDG",
  arcus: "USDG",
  ondoperps: "USD",
};

const KNOWN_SUFFIXES = [
  "-USD.P",
  "-USDT",
  "-USDC",
  "-USDG",
  "-USD1",
  "-USD",
  "USDT",
  "USDC",
  "USDG",
  "USD1",
];

export function splitSymbol(
  symbol: string,
  opts?: { exchangeId?: string; settlementCurrency?: string | null },
): { base: string; quote: string | null } {
  const raw = symbol.startsWith("io:") ? symbol.slice(3) : symbol;
  let base = raw;
  let inferredQuote: string | null = null;

  for (const suffix of KNOWN_SUFFIXES) {
    if (raw.length > suffix.length && raw.endsWith(suffix)) {
      base = raw.slice(0, raw.length - suffix.length);
      if (suffix === "-USD.P") {
        inferredQuote = "USD";
      } else {
        inferredQuote = suffix.startsWith("-") ? suffix.slice(1) : suffix;
      }
      break;
    }
  }

  // Prefer explicit settlementCurrency (e.g. Arcus `NVDA-USD` actually settles in `USDG`),
  // then venue default for `-USD` or suffixless symbols, then suffix itself.
  const explicit = opts?.settlementCurrency?.trim() || null;
  const venueDefault = opts?.exchangeId ? DEFAULT_QUOTE_BY_VENUE[opts.exchangeId] ?? null : null;
  const quote =
    explicit ??
    (inferredQuote && inferredQuote !== "USD" ? inferredQuote : null) ??
    venueDefault ??
    inferredQuote;

  return { base, quote };
}

/** Clean base symbol for display (strips `io:` prefix and quote suffixes). */
export function displaySymbol(symbol: string): string {
  return splitSymbol(symbol).base;
}
