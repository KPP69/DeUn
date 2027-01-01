import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  Button,
  DataTable,
  Icon,
  Input,
  MultiSelectDropdown,
  RefreshButton,
  SplitPair,
  SymbolLabel,
  TableSkeleton,
  Tooltip,
  UnstyledButton,
  tdClsCompact,
  trCls,
} from "../components/ui";
import PageState from "../components/PageState";
import { useMarketSearch } from "../hooks/useMarketSearch";
import { useVenueSchemas } from "../hooks/useVenueSchemas";
import { fmtClock, fmtPct, fmtPrice, fmtQty, fmtTime, fmtUsdCompact } from "../lib/format";
import type { MarketInfo, OrderBook } from "../lib/types";
import { useLiveStore } from "../store/useLiveStore";
import { useShellActions } from "../store/useShellActions";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

const COL_WIDTHS: (number | string)[] = ["13%", "25%", "13%", "20%", "20%", "9%"];

function sortPriceOf(m: MarketInfo, books: Record<string, OrderBook>): number {
  if (m.markPx != null && Number.isFinite(m.markPx) && m.markPx > 0) return m.markPx;
  const book = books[`${m.exchangeId}:${m.symbol}`];
  const rawBid = book?.bids[0]?.[0] ?? m.bidPx;
  const rawAsk = book?.asks[0]?.[0] ?? m.askPx;
  const bid = rawBid != null && Number.isFinite(rawBid) && rawBid > 0 ? rawBid : null;
  const ask = rawAsk != null && Number.isFinite(rawAsk) && rawAsk > 0 ? rawAsk : null;
  if (bid != null && ask != null) return (bid + ask) / 2;
  return bid ?? ask ?? -1;
}

export function computeLockedOrder(
  results: MarketInfo[],
  books: Record<string, OrderBook>,
  priceSort: "desc" | "asc",
): { keys: string[]; allMissing: boolean } {
  const dir = priceSort === "desc" ? -1 : 1;
  const allMissing = results.length > 0 && results.every((r) => sortPriceOf(r, books) < 0);
  const sorted = [...results].sort((a, b) => {
    const pa = sortPriceOf(a, books);
    const pb = sortPriceOf(b, books);
    if ((pa < 0) !== (pb < 0)) return pa < 0 ? 1 : -1;
    return pa === pb ? a.exchangeId.localeCompare(b.exchangeId) : (pa - pb) * dir;
  });
  return { keys: sorted.map((r) => `${r.exchangeId}:${r.symbol}`), allMissing };
}

export function applyLockedOrder(results: MarketInfo[], orderedKeys: string[]): MarketInfo[] {
  const byKey = new Map<string, MarketInfo>(results.map((r) => [`${r.exchangeId}:${r.symbol}`, r]));
  const out: MarketInfo[] = [];
  const seen = new Set<string>();
  for (const k of orderedKeys) {
    const item = byKey.get(k);
    if (item) { out.push(item); seen.add(k); }
  }
  for (const r of results) {
    if (!seen.has(`${r.exchangeId}:${r.symbol}`)) out.push(r);
  }
  return out;
}

const EMPTY_PAIR = <SplitPair left="—" right="—" leftClassName="text-ds-text-3" rightClassName="text-ds-text-3" />;
const fundingToneCls = (v: number | null, threshold = 0) => (v == null || !Number.isFinite(v) ? "text-ds-text-3" : Math.abs(v) < threshold ? "" : v > 0 ? "text-ds-up" : v < 0 ? "text-ds-down" : "");
const posPx = (v: number | null | undefined) => (v != null && Number.isFinite(v) && v > 0 ? v : null);

/** Granular `React.memo` cells subscribing strictly to `s.books[bookKey]` to isolate WS ticks. */
const MarketBookCells = React.memo(function MarketBookCells({
  bookKey, markPx, fallbackBid, fallbackAsk, tickSize,
}: {
  bookKey: string; markPx: number | null; fallbackBid: number | null; fallbackAsk: number | null; tickSize: number | null;
}) {
  const book = useLiveStore((s) => s.books[bookKey]);
  const bidPx = posPx(book?.bids[0]?.[0]) ?? posPx(fallbackBid);
  const askPx = posPx(book?.asks[0]?.[0]) ?? posPx(fallbackAsk);
  const liveMark = posPx(markPx) ?? (bidPx != null && askPx != null ? (bidPx + askPx) / 2 : null);

  return (
    <>
      <td className={`${tdClsCompact} num whitespace-nowrap`}>
        {liveMark != null ? fmtPrice(liveMark, tickSize) : <span className="text-ds-text-3">—</span>}
      </td>
      <td className="text-left px-2.5 py-2 text-[13px] whitespace-nowrap">
        {bidPx != null || askPx != null ? (
          <SplitPair left={fmtPrice(bidPx, tickSize)} right={fmtPrice(askPx, tickSize)} leftClassName="text-ds-up font-medium" rightClassName="text-ds-down font-medium" />
        ) : EMPTY_PAIR}
      </td>
    </>
  );
});

const MarketDetailRow = React.memo(function MarketDetailRow({ m, bookKey }: { m: MarketInfo; bookKey: string }) {
  const book = useLiveStore((s) => s.books[bookKey]);
  const bidPx = posPx(book?.bids[0]?.[0]) ?? posPx(m.bidPx);
  const askPx = posPx(book?.asks[0]?.[0]) ?? posPx(m.askPx);
  const midPx = bidPx != null && askPx != null ? (bidPx + askPx) / 2 : posPx(m.midPx);
  const detail: [string, React.ReactNode][] = [
    ["指数价", fmtPrice(m.indexPx, m.tickSize)],
    ["中间价", fmtPrice(midPx, m.tickSize)],
    ["资金费率", m.fundingRateRaw != null ? fmtPct(m.fundingRateRaw * 100, 4, true) : "—"],
    ["价格步长", fmtQty(m.tickSize)],
    ["数量步长", fmtQty(m.stepSize)],
    ["结算币种", m.settlementCurrency],
    ["目录更新", fmtClock(m.updatedAt)],
    ["持仓量", fmtUsdCompact(m.openInterestUsd)],
    ["成交额", fmtUsdCompact(m.volume24hUsd)],
    ["下次结算", fmtTime(m.nextFundingTime)],
    ["最小名义", m.minNotional == null ? "—" : `$${fmtQty(m.minNotional)}`],
    ["最大杠杆", m.maxLeverage == null || !Number.isFinite(m.maxLeverage) ? "—" : `${Math.floor(m.maxLeverage)}x`],
    ["费率周期", m.fundingIntervalHours == null || !Number.isFinite(m.fundingIntervalHours) ? "—" : `${m.fundingIntervalHours}h`],
    ["盘口更新", book ? fmtClock(book.ts) : "—"],
  ];

  return (
    <tr className="border-t border-ds-line bg-ds-panel-2/50">
      <td colSpan={6} className="px-4 py-3 text-left">
        <div className="space-y-3 text-xs">
          {[detail.slice(0, 7), detail.slice(7)].map((block, b) => (
            <div key={b} className="grid grid-cols-4 lg:grid-cols-7 gap-x-2 gap-y-1">
              {block.map(([label]) => <div key={label} className="text-ds-text-3">{label}</div>)}
              {block.map(([label, value]) => (
                <div key={label} className={`min-w-0 break-words num ${b === 0 ? "text-ds-text-1" : "text-ds-text-2"}`}>{value}</div>
              ))}
            </div>
          ))}
        </div>
      </td>
    </tr>
  );
});

/** Pure visibility predicate for the top-bar Reset button on DataPage. */
export function shouldShowDataReset(query: string, submittedQuery: string, searched: boolean): boolean {
  return Boolean(query.trim() || submittedQuery || searched);
}

export default function DataPage() {
  const {
    query, setQuery, submittedQuery, checked, setChecked, results, searchGen, searched, searching,
    notReady, searchError, retrySearch, refreshing, venueStatus, expandedKey, setExpandedKey,
    searchNow, clearSearch, onRefresh,
  } = useMarketSearch();
  const { schemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const venueName = useCallback((id: string) => names[id] ?? id, [names]);
  const [priceSort, setPriceSort] = useState<"desc" | "asc">("desc");
  const [orderedKeys, setOrderedKeys] = useState<string[]>([]);
  const lockedWithoutPricesRef = useRef(false);
  const resultsRef = useRef(results);
  resultsRef.current = results;

  // Lock row order ONLY on fresh search (`searchGen`) or explicit header sort toggle (`priceSort`).
  useEffect(() => {
    const { keys, allMissing } = computeLockedOrder(resultsRef.current, useLiveStore.getState().books, priceSort);
    lockedWithoutPricesRef.current = allMissing;
    setOrderedKeys(keys);
  }, [searchGen, priceSort]);

  // C31 + N25: Re-lock once as soon as real prices arrive after a cold start with all missing prices.
  useEffect(() => {
    if (!lockedWithoutPricesRef.current || results.length === 0) return;
    const tryRelock = (snapBooks: Record<string, OrderBook>) => {
      if (!lockedWithoutPricesRef.current || !results.some((r) => sortPriceOf(r, snapBooks) >= 0)) return false;
      lockedWithoutPricesRef.current = false;
      setOrderedKeys(computeLockedOrder(results, snapBooks, priceSort).keys);
      return true;
    };
    if (tryRelock(useLiveStore.getState().books)) return;
    const unsub = useLiveStore.subscribe((s) => { if (tryRelock(s.books)) unsub(); });
    return unsub;
  }, [results, priceSort]);

  const orderedResults = useMemo(() => applyLockedOrder(results, orderedKeys), [results, orderedKeys]);

  const prevVenueErrors = useRef<Map<string, string | null> | null>(null);
  useEffect(() => {
    if (!venueStatus) return;
    const cur = new Map(venueStatus.venues.map((v) => [v.exchangeId, v.error ?? null] as const));
    const prev = prevVenueErrors.current;
    prevVenueErrors.current = cur;
    if (prev == null) return;
    for (const [id, err] of cur) {
      if (err != null && prev.get(id) !== err) toast.error(`${venueName(id)} 拉取失败：${err}`);
    }
  }, [venueStatus, venueName]);

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  const showReset = shouldShowDataReset(query, submittedQuery, searched);
  useLayoutEffect(() => {
    register("data", {
      left: (
        <>
          <RefreshButton onClick={onRefresh} loading={refreshing} />
          {showReset && <Button variant="secondary" size="md" onClick={clearSearch}>重置</Button>}
        </>
      ),
    });
    return () => unregister("data");
  }, [register, unregister, refreshing, onRefresh, clearSearch, showReset]);

  const submitSearch = useCallback((override?: string) => {
    if ((override ?? query).trim()) searchNow(override);
  }, [query, searchNow]);

  const headers: React.ReactNode[] = [
    "交易所",
    "标的",
    <UnstyledButton
      key="price-sort"
      onClick={() => setPriceSort((d) => (d === "desc" ? "asc" : "desc"))}
      className="inline-flex items-center gap-1 text-xs font-medium text-ds-text-2 hover:text-ds-text-1 transition-colors ds-focus-ring rounded-ds-xs"
    >
      <span>标记价</span>
      <Icon name={priceSort === "desc" ? "arrow-down" : "arrow-up"} size={12} />
    </UnstyledButton>,
    "买/卖",
    "资金费 / 年化",
    "杠杆",
  ];

  return (
    <div>
      <div className="flex items-center gap-2 mb-3">
        <div className="flex-1 min-w-0">
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key !== "Enter") return;
              e.preventDefault();
              if (query.trim()) submitSearch();
              else clearSearch();
            }}
            placeholder="输入 BTC、ETH、SOL、NVDA 等标的名称"
          />
        </div>
        <Button onClick={() => submitSearch()} disabled={!query.trim()} className="shrink-0">搜索</Button>
        <div className="w-48 shrink-0">
          <MultiSelectDropdown options={(schemas ?? []).map((e) => ({ value: e.id, label: e.name }))} values={checked} onChange={setChecked} label="交易所" />
        </div>
      </div>

      {!searched && !searching ? (
        <PageState empty>输入 BTC、ETH、SOL、NVDA 等标的名称，查询 7 所实时对比数据。</PageState>
      ) : searching && results.length === 0 ? (
        <TableSkeleton rows={6} cols={6} colWidths={COL_WIDTHS} />
      ) : notReady ? (
        <PageState empty>目录未就绪，正在拉取…</PageState>
      ) : searchError ? (
        <PageState error={`搜索失败：${searchError}`} onRetry={retrySearch} />
      ) : orderedResults.length === 0 ? (
        <PageState empty>未找到包含「{submittedQuery.trim()}」的标的。</PageState>
      ) : (
        <div className="mb-6">
          <DataTable headers={headers} minWidth={840} colWidths={COL_WIDTHS} disableVirtualization={expandedKey !== null}>
            {orderedResults.map((m) => {
              const key = `${m.exchangeId}:${m.symbol}`;
              const toggle = () => setExpandedKey((cur) => (cur === key ? null : key));
              return (
                <React.Fragment key={key}>
                  <tr
                    className={`${trCls} cursor-pointer`}
                    tabIndex={0}
                    onClick={toggle}
                    onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); toggle(); } }}
                  >
                    <td className={tdClsCompact}>{venueName(m.exchangeId)}</td>
                    <td className={tdClsCompact}>
                      <Tooltip content={m.symbol}>
                        <SymbolLabel symbol={m.symbol} exchangeId={m.exchangeId} settlementCurrency={m.settlementCurrency} />
                      </Tooltip>
                    </td>
                    <MarketBookCells bookKey={key} markPx={m.markPx} fallbackBid={m.bidPx} fallbackAsk={m.askPx} tickSize={m.tickSize} />
                    <td className="text-left px-2.5 py-2 text-[13px] whitespace-nowrap">
                      {m.funding1h != null || m.fundingApr != null ? (
                        <SplitPair
                          left={m.funding1h == null ? "—" : fmtPct(m.funding1h * 100, 4, true)}
                          right={m.fundingApr == null ? "—" : fmtPct(m.fundingApr, 2, true)}
                          leftClassName={fundingToneCls(m.funding1h, 0.5e-6)}
                          rightClassName={fundingToneCls(m.fundingApr, 0.005)}
                        />
                      ) : EMPTY_PAIR}
                    </td>
                    <td className={`${tdClsCompact} num whitespace-nowrap`}>
                      {m.maxLeverage == null || !Number.isFinite(m.maxLeverage) ? "—" : `${Math.floor(m.maxLeverage)}x`}
                    </td>
                  </tr>
                  {expandedKey === key && <MarketDetailRow m={m} bookKey={key} />}
                </React.Fragment>
              );
            })}
          </DataTable>
        </div>
      )}
    </div>
  );
}
