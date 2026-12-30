import { displaySymbol } from "./symbol";
import type {
  AccountLive,
  AccountView,
  StrategyPairView,
  VenueSchema,
} from "./types";

export type PositionRow = {
  accountId: string;
  adapterId: string;
  symbol: string;
  side: string;
  qty: number;
  entryPrice: number;
  markPrice: number;
  unrealizedPnl: number;
  currency: string;
};

export interface DedupeLivePositionsOptions {
  /**
   * When explicitly provided (including `[]`), only positions belonging to
   * these accounts are kept. When `null` or `undefined` (accounts not yet
   * loaded), all live accounts are included so real positions are never
   * temporarily hidden.
   */
  accounts?: readonly Pick<AccountView, "id">[] | null;
  schemas?: readonly Pick<VenueSchema, "id" | "symbolPrefix">[] | null;
  pairs?: readonly StrategyPairView[] | null;
}

/**
 * Single source of truth for deduplicating live positions across shared-wallet
 * accounts (e.g. Hyperliquid + Entropy sharing the same `walletKey`).
 *
 * Ownership priority for duplicate `(walletKey, symbol, side)` entries:
 * 1. Symbol matches account's `VenueSchema.symbolPrefix` (case-insensitive) —
 *    e.g. `io:*` belongs to `entropy`, unprefixed belongs to `hyperliquid`.
 * 2. Account is currently holding an active strategy lease for that symbol.
 * 3. Lexicographically smallest `accountId` (deterministic tie-breaker).
 */
export function dedupeLivePositions(
  live: Record<string, AccountLive>,
  opts: DedupeLivePositionsOptions = {},
): PositionRow[] {
  const knownIds = opts.accounts != null ? new Set(opts.accounts.map((a) => a.id)) : null;

  const prefixByAdapter = new Map<string, string>();
  const allPrefixes: string[] = [];
  if (opts.schemas) {
    for (const s of opts.schemas) {
      const p = (s.symbolPrefix ?? "").trim().toLowerCase();
      if (p) {
        prefixByAdapter.set(s.id.toLowerCase(), p);
        if (!allPrefixes.includes(p)) allPrefixes.push(p);
      }
    }
  }

  const leasedAccountSymbols = new Set<string>();
  if (opts.pairs) {
    for (const pair of opts.pairs) {
      if (!pair.leaseOwnerStrategyId) continue;
      const sym = pair.leaseSymbol ? displaySymbol(pair.leaseSymbol).trim().toLowerCase() : "";
      if (sym) {
        leasedAccountSymbols.add(`${pair.legA.accountId}:${sym}`);
        leasedAccountSymbols.add(`${pair.legB.accountId}:${sym}`);
      }
    }
  }

  const scoreCandidate = (row: PositionRow): number => {
    const adapterLower = (row.adapterId ?? "").toLowerCase();
    const symLower = (row.symbol ?? "").trim().toLowerCase();
    const ownPrefix = prefixByAdapter.get(adapterLower) ?? "";
    let score = 0;

    if (ownPrefix) {
      score += symLower.startsWith(ownPrefix) ? 100 : -50;
    } else if (allPrefixes.length > 0) {
      const matchesOtherPrefix = allPrefixes.some((p) => symLower.startsWith(p));
      score += matchesOtherPrefix ? -50 : 100;
    }

    const normBase = displaySymbol(row.symbol).trim().toLowerCase();
    if (leasedAccountSymbols.has(`${row.accountId}:${normBase}`)) {
      score += 20;
    }
    return score;
  };

  const result: PositionRow[] = [];
  const sharedByKey = new Map<string, { idx: number; row: PositionRow; score: number }>();

  for (const acc of Object.values(live)) {
    if (knownIds && !knownIds.has(acc.accountId)) continue;
    if (!acc.positions?.length) continue;
    const walletKey = (acc.walletKey ?? "").trim().toLowerCase();

    for (const p of acc.positions) {
      if (!Number.isFinite(p.qty) || Math.abs(p.qty) <= 0) continue;
      const row: PositionRow = {
        ...p,
        accountId: acc.accountId,
        adapterId: acc.adapterId,
        currency: acc.currency,
      };
      if (!walletKey) {
        result.push(row);
        continue;
      }
      const dedupeKey = `${walletKey}|${p.symbol.trim().toUpperCase()}|${p.side}`;
      const score = scoreCandidate(row);
      const prev = sharedByKey.get(dedupeKey);
      if (!prev) {
        sharedByKey.set(dedupeKey, { idx: result.length, row, score });
        result.push(row);
      } else if (
        score > prev.score ||
        (score === prev.score && row.accountId.localeCompare(prev.row.accountId) < 0)
      ) {
        result[prev.idx] = row;
        sharedByKey.set(dedupeKey, { idx: prev.idx, row, score });
      }
    }
  }

  return result;
}
