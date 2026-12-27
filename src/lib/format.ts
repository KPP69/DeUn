/**
 * Unified number & time formatting — single source of truth across all pages.
 * Missing/invalid inputs always return `—`, never `0` or blank.
 */

function trimZeros(s: string): string {
  if (!s.includes(".")) return s;
  return s.replace(/0+$/, "").replace(/\.$/, "");
}

function tickDecimals(tick?: number | null): number | null {
  if (!tick || tick <= 0 || !Number.isFinite(tick)) return null;
  return Math.max(0, Math.min(8, -Math.floor(Math.log10(tick))));
}

function fmtHugeInteger(n: number): string {
  const sign = n < 0 ? "-" : "";
  try {
    return `${sign}${BigInt(Math.trunc(Math.abs(n))).toString()}`;
  } catch {
    return `${sign}${Math.trunc(Math.abs(n)).toLocaleString("en-US", { useGrouping: false })}`;
  }
}

/** Price: uses tick decimals when provided, otherwise adaptive 2–8 decimals.
 * Never outputs NaN/Infinity/scientific notation and never rounds >= 1e-8 to "0". */
export function fmtPrice(px: number | null | undefined, tick?: number | null): string {
  if (px == null || !Number.isFinite(px)) return "—";
  const abs = Math.abs(px);
  if (abs === 0) return "0";
  if (abs >= 1e21) return fmtHugeInteger(px);
  const adaptiveDec =
    abs >= 1000 ? 2 : abs >= 1 ? 4 : abs >= 0.01 ? 5 : abs >= 1e-8 ? 8 : Math.min(12, Math.ceil(-Math.log10(abs)) + 2);
  let dec = tickDecimals(tick) ?? adaptiveDec;
  let out = trimZeros(px.toFixed(dec));
  // N23b: never round a non-zero price >= 1e-12 down to "0" due to a coarse tick.
  if ((out === "0" || out === "-0") && abs >= 1e-12) {
    dec = Math.max(adaptiveDec, Math.min(12, Math.ceil(-Math.log10(abs)) + 2));
    out = trimZeros(px.toFixed(dec));
  }
  if (out === "-0") return "0";
  return out;
}

/** Quantity / step size without scientific notation. */
export function fmtQty(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const abs = Math.abs(n);
  if (abs === 0) return "0";
  if (abs >= 1e21) return fmtHugeInteger(n);
  const dec = abs >= 1e-8 ? 8 : Math.min(12, Math.ceil(-Math.log10(abs)) + 2);
  const out = trimZeros(n.toFixed(dec));
  if (out === "-0") return "0";
  return out;
}

const USD_FMT = new Intl.NumberFormat("en-US", {
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
});

/** USD amount: `$12,345.67` (with optional explicit `+`/`-` sign). Never outputs `-$0.00`. */
export function fmtUsd(n: number | null | undefined, signed = false): string {
  if (n == null || !Number.isFinite(n)) return "—";
  if (Math.abs(n) < 0.005) return "$0.00";
  const abs = USD_FMT.format(Math.abs(n));
  if (n < 0) return `-$${abs}`;
  if (signed && n > 0) return `+$${abs}`;
  return `$${abs}`;
}


/** Small-fee USD formatter: preserves 4-decimal precision for sub-cent fees (e.g. `$0.0023`),
 * shows `<$0.0001` for microscopic non-zero fees, `$0.00` for zero, and `—` for missing values. */
export function fmtFeeUsd(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const abs = Math.abs(n);
  if (abs === 0) return "$0.00";
  if (abs < 0.0001) return n < 0 ? "<-$0.0001" : "<$0.0001";
  if (abs < 0.01) return `${n < 0 ? "-" : ""}$${trimZeros(abs.toFixed(4))}`;
  return fmtUsd(n);
}

/** Compact USD amount: `$3.41B` / `-$1.50M` / `$12.5K` / `$480` (N23a). */
export function fmtUsdCompact(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  const abs = Math.abs(v);
  if (abs < 0.5) return "$0";
  const sign = v < 0 ? "-" : "";
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `${sign}$${(abs / 1e3).toFixed(1)}K`;
  return `${sign}$${abs.toFixed(0)}`;
}

/** Percentage (input already in %, e.g. 12.34 -> "+12.34%"). */
export function fmtPct(n: number | null | undefined, decimals = 2, signed = true): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const threshold = 0.5 * 10 ** -decimals;
  const normalized = Object.is(n, -0) || Math.abs(n) < threshold ? 0 : n;
  const prefix = signed && normalized > 0 ? "+" : "";
  return `${prefix}${trimZeros(normalized.toFixed(decimals))}%`;
}

/** Basis points (e.g. 12.3 -> "+12.3 bps"). */
export function fmtBps(n: number | null | undefined, decimals = 1, signed = false): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const threshold = 0.5 * 10 ** -decimals;
  const normalized = Object.is(n, -0) || Math.abs(n) < threshold ? 0 : n;
  const prefix = signed && normalized > 0 ? "+" : "";
  return `${prefix}${trimZeros(normalized.toFixed(decimals))} bps`;
}

/** Fixed 1-decimal number without unit (for bps/score table columns); null/NaN -> `—`. */
export function fmtNum1(n: number | null | undefined, signed = false): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const normalized = Object.is(n, -0) || Math.abs(n) < 0.05 ? 0 : n;
  const prefix = signed && normalized > 0 ? "+" : "";
  return `${prefix}${normalized.toFixed(1)}`;
}

/** `HH:MM:SS` (24h, direct integer formatting — zero Intl allocation); null -> `—`. */
export function fmtClock(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

/** Smart local timestamp: `HH:MM:SS` when same calendar day, `MM-DD HH:MM:SS` otherwise. */
export function fmtTimeSmart(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  const d = new Date(ms);
  const now = new Date();
  const clock = fmtClock(ms);
  if (
    d.getFullYear() === now.getFullYear() &&
    d.getMonth() === now.getMonth() &&
    d.getDate() === now.getDate()
  ) {
    return clock;
  }
  const mo = String(d.getMonth() + 1).padStart(2, "0");
  const da = String(d.getDate()).padStart(2, "0");
  return `${mo}-${da} ${clock}`;
}

/** Full local date-time (`YYYY/MM/DD HH:MM:SS`, 24h); null -> `—`. */
export function fmtTime(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  return new Date(ms).toLocaleString("zh-CN", { hour12: false });
}

/** Fixed-decimal finite number formatter; non-finite/null returns fallback, normalizes -0. */
export function fmtFixed(
  v: number | null | undefined,
  digits = 2,
  suffix = "",
  signed = false,
  fallback = "—",
): string {
  if (v == null || !Number.isFinite(v)) return fallback;
  const threshold = 0.5 * 10 ** -digits;
  const normalized = Object.is(v, -0) || Math.abs(v) < threshold ? 0 : v;
  const prefix = signed && normalized > 0 ? "+" : "";
  return `${prefix}${normalized.toFixed(digits)}${suffix}`;
}

/** Signed EV USD amount: shows `<-$0.01` / `<+$0.01` for tiny non-zero values
 * so colored EV text never displays `$0.00` without a sign, and `$0.00` for true zero. */
export function fmtSignedUsdEv(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  if (v < -1e-6 && v > -0.005) return "<-$0.01";
  if (v > 1e-6 && v < 0.005) return "<+$0.01";
  return fmtUsd(v, true);
}

/** Significant-digit finite number formatter; non-finite/null returns `—`.
 * Never emits scientific notation for `1 <= |v| < 1e21` (e.g. `12345` -> `"12345"`, not `"1.235e+4"`). */
export function fmtSig(v: number | null | undefined, sigFigs = 4): string {
  if (v == null || !Number.isFinite(v)) return "—";
  const normalized = Object.is(v, -0) ? 0 : v;
  const abs = Math.abs(normalized);
  if (abs === 0) return "0";
  if (abs >= 1e21) return fmtHugeInteger(normalized);
  if (abs >= 1) {
    const intDigits = Math.floor(Math.log10(abs)) + 1;
    const dec = Math.max(0, sigFigs - intDigits);
    return trimZeros(normalized.toFixed(dec));
  }
  const leadZeros = Math.max(0, -Math.floor(Math.log10(abs)) - 1);
  const dec = Math.min(12, leadZeros + sigFigs);
  const out = trimZeros(normalized.toFixed(dec));
  return out === "-0" ? "0" : out;
}

/** Unified Maker/Taker fee pair string in bps (e.g. `1.5/4.5 bps`); missing returns `—`. */
export function fmtFeePair(
  makerPct: number | null | undefined,
  takerPct: number | null | undefined,
  wrapParens = false,
): string {
  if (
    makerPct == null ||
    takerPct == null ||
    !Number.isFinite(makerPct) ||
    !Number.isFinite(takerPct)
  ) {
    return wrapParens ? "" : "—";
  }
  const mVal = makerPct * 100;
  const tVal = takerPct * 100;
  if (!Number.isFinite(mVal) || !Number.isFinite(tVal)) {
    return wrapParens ? "" : "—";
  }
  const mNorm = Object.is(mVal, -0) || Math.abs(mVal) < 0.05 ? 0 : mVal;
  const tNorm = Object.is(tVal, -0) || Math.abs(tVal) < 0.05 ? 0 : tVal;
  const m = trimZeros(mNorm.toFixed(1));
  const t = trimZeros(tNorm.toFixed(1));
  return wrapParens ? `(${m}/${t} bps)` : `${m}/${t} bps`;
}
