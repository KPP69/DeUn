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

const COL_WIDTHS = ["14%", "14%", "16%", "22%", "22%", "12%"];
const RECENT_KEY = "desss:data-recent-searches";

export function sortPriceOf(m: MarketInfo, books: Record<string, OrderBook>): number {
  if (m.markPx != null && m.markPx > 0) return m.markPx;
  const book = books[`${m.exchangeId}:${m.symbol}`];
  const bid = book?.bids[0]?.[0] ?? m.bidPx;
  const ask = book?.asks[0]?.[0] ?? m.askPx;
  if (bid != null && ask != null) return (bid + ask) / 2;
  return bid ?? ask ?? -1;
}

export function computeLockedOrder(
  results: MarketInfo[],
  books: Record<string, OrderBook>,
  priceSort: "desc" | "asc",
): { keys: string[]; allMissing: boolean } {
  const dir = priceSort === "desc" ? -1 : 1;
  let allMissing = results.length > 0;
  const sorted = [...results].sort((a, b) => {
    const pa = sortPriceOf(a, books);
    const pb = sortPriceOf(b, books);
    if (pa >= 0 || pb >= 0) allMissing = false;
    if (pa === pb) return a.exchangeId.localeCompare(b.exchangeId);
    return (pa - pb) * dir;
  });
  if (results.length === 1 && sortPriceOf(results[0], books) >= 0) {
    allMissing = false;
  }
  return {
    keys: sorted.map((r) => `${r.exchangeId}:${r.symbol}`),
    allMissing,
  };
}

export function applyLockedOrder(
  results: MarketInfo[],
  orderedKeys: string[],
): MarketInfo[] {
  const byKey = new Map<string, MarketInfo>();
  for (const r of results) byKey.set(`${r.exchangeId}:${r.symbol}`, r);
  const out: MarketInfo[] = [];
  const seen = new Set<string>();
  for (const k of orderedKeys) {
    const item = byKey.get(k);
    if (item) {
      out.push(item);
      seen.add(k);
    }
  }
  for (const r of results) {
    const k = `${r.exchangeId}:${r.symbol}`;
    if (!seen.has(k)) out.push(r);
  }
  return out;
}

/**
 * Granular `React.memo` cells subscribing strictly to `s.books[bookKey]` so
 * high-frequency WS ticks only re-render the 1–3 rows whose book changed.
 */
const MarketBookCells = React.memo(function MarketBookCells({
  bookKey,
  markPx,
  fallbackBid,
  fallbackAsk,
  tickSize,
}: {
  bookKey: string;
  markPx: number | null;
  fallbackBid: number | null;
  fallbackAsk: number | null;
  tickSize: number | null;
}) {
  const book = useLiveStore((s) => s.books[bookKey]);
  const bidPx = book?.bids[0]?.[0] ?? fallbackBid ?? null;
  const askPx = book?.asks[0]?.[0] ?? fallbackAsk ?? null;
  const liveMark = markPx ?? (bidPx != null && askPx != null ? (bidPx + askPx) / 2 : null);

  return (
    <>
      <td className={`${tdClsCompact} num whitespace-nowrap`}>
        {liveMark != null ? fmtPrice(liveMark, tickSize) : <span className="text-ds-text-3">—</span>}
      </td>
      <td className="text-left px-2.5 py-2 text-[13px] whitespace-nowrap">
        {bidPx != null || askPx != null ? (
          <SplitPair
            left={fmtPrice(bidPx, tickSize)}
            right={fmtPrice(askPx, tickSize)}
            leftClassName="text-ds-up font-medium"
            rightClassName="text-ds-down font-medium"
          />
        ) : (
          <SplitPair
            left="—"
            right="—"
            leftClassName="text-ds-text-3"
            rightClassName="text-ds-text-3"
          />
        )}
      </td>
    </>
  );
});

const MarketDetailRow = React.memo(function MarketDetailRow({
  m,
  bookKey,
}: {
  m: MarketInfo;
  bookKey: string;
}) {
  const book = useLiveStore((s) => s.books[bookKey]);
  const bidPx = book?.bids[0]?.[0] ?? m.bidPx ?? null;
  const askPx = book?.asks[0]?.[0] ?? m.askPx ?? null;
  const midPx = bidPx != null && askPx != null ? (bidPx + askPx) / 2 : m.midPx ?? null;

  const detail: [string, React.ReactNode][] = [
    ["指数价", fmtPrice(m.indexPx, m.tickSize)],
    ["中间价", fmtPrice(midPx, m.tickSize)],
    [
      "资金费率",
      m.fundingRateRaw != null ? fmtPct(m.fundingRateRaw * 100, 4, true) : "—",
    ],
    ["价格步长", fmtQty(m.tickSize)],
    ["数量步长", fmtQty(m.stepSize)],
    ["结算币种", m.settlementCurrency],
    ["目录更新", fmtClock(m.updatedAt)],
    ["持仓量", fmtUsdCompact(m.openInterestUsd)],
    ["成交额", fmtUsdCompact(m.volume24hUsd)],
    ["下次结算", fmtTime(m.nextFundingTime)],
    ["最小名义", m.minNotional == null ? "—" : `$${fmtQty(m.minNotional)}`],
    ["最大杠杆", m.maxLeverage == null ? "—" : `${Math.floor(m.maxLeverage)}x`],
    ["费率周期", m.fundingIntervalHours == null ? "—" : `${m.fundingIntervalHours}h`],
    ["盘口更新", book ? fmtClock(book.ts) : "—"],
  ];

  return (
    <tr className="border-t border-ds-line bg-ds-panel-2/50">
      <td colSpan={6} className="px-4 py-3 text-left">
        <div className="space-y-3 text-xs">
          {[detail.slice(0, 7), detail.slice(7)].map((block, b) => (
            <div key={b} className="grid grid-cols-4 lg:grid-cols-7 gap-x-2 gap-y-1">
              {block.map(([label]) => (
                <div key={label} className="text-ds-text-3">
                  {label}
                </div>
              ))}
              {block.map(([label, value]) => (
                <div
                  key={label}
                  className={`min-w-0 break-words num ${b === 0 ? "text-ds-text-1" : "text-ds-text-2"}`}
                >
                  {value}
                </div>
              ))}
            </div>
          ))}
        </div>
      </td>
    </tr>
  );
});

function marketRowNodes({
  rows,
  expandedKey,
  onToggle,
  venueName,
}: {
  rows: MarketInfo[];
  expandedKey: string | null;
  onToggle: (key: string) => void;
  venueName: (id: string) => string;
}): React.ReactNode[] {
  return rows.map((m) => {
    const key = `${m.exchangeId}:${m.symbol}`;
    const rateCls =
      m.funding1h == null
        ? "text-ds-text-3"
        : m.funding1h > 0
          ? "text-ds-up"
          : m.funding1h < 0
            ? "text-ds-down"
            : "";
    const aprCls =
      m.fundingApr == null
        ? "text-ds-text-3"
        : m.fundingApr > 0
          ? "text-ds-up"
          : m.fundingApr < 0
            ? "text-ds-down"
            : "";

    return (
      <React.Fragment key={key}>
        <tr
          className={`${trCls} cursor-pointer`}
          tabIndex={0}
          onClick={() => onToggle(key)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              onToggle(key);
            }
          }}
        >
          <td className={tdClsCompact}>{venueName(m.exchangeId)}</td>
          <td className={tdClsCompact}>
            <Tooltip content={m.symbol}>
              <SymbolLabel
                symbol={m.symbol}
                exchangeId={m.exchangeId}
                settlementCurrency={m.settlementCurrency}
              />
            </Tooltip>
          </td>
          <MarketBookCells
            bookKey={key}
            markPx={m.markPx}
            fallbackBid={m.bidPx}
            fallbackAsk={m.askPx}
            tickSize={m.tickSize}
          />
          <td className="text-left px-2.5 py-2 text-[13px] whitespace-nowrap">
            {m.funding1h != null || m.fundingApr != null ? (
              <SplitPair
                left={m.funding1h == null ? "—" : fmtPct(m.funding1h * 100, 4, true)}
                right={m.fundingApr == null ? "—" : fmtPct(m.fundingApr, 2, true)}
                leftClassName={rateCls}
                rightClassName={aprCls}
              />
            ) : (
              <SplitPair
                left="—"
                right="—"
                leftClassName="text-ds-text-3"
                rightClassName="text-ds-text-3"
              />
            )}
          </td>
          <td className={`${tdClsCompact} num whitespace-nowrap`}>
            {m.maxLeverage == null ? "—" : `${Math.floor(m.maxLeverage)}x`}
          </td>
        </tr>
        {expandedKey === key && <MarketDetailRow m={m} bookKey={key} />}
      </React.Fragment>
    );
  });
}

export default function DataPage() {
  const search = useMarketSearch();
  const { schemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const venueName = useCallback((id: string) => names[id] ?? id, [names]);

  const [priceSort, setPriceSort] = useState<"desc" | "asc">("desc");
  const [orderedKeys, setOrderedKeys] = useState<string[]>([]);
  const [recentQueries, setRecentQueries] = useState<string[]>(() => {
    try {
      const raw = localStorage.getItem(RECENT_KEY);
      const parsed = raw ? JSON.parse(raw) : [];
      return Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === "string").slice(0, 6) : [];
    } catch {
      return [];
    }
  });
  const lockedWithoutPricesRef = useRef(false);

  const {
    query,
    setQuery,
    submittedQuery,
    checked,
    setChecked,
    results,
    searchGen,
    searched,
    searching,
    notReady,
    searchError,
    retrySearch,
    refreshing,
    venueStatus,
    expandedKey,
    setExpandedKey,
    searchNow,
    clearSearch,
    onRefresh,
  } = search;

  // Lock row order ONLY on fresh search (`searchGen`) or explicit header sort toggle (`priceSort`).
  useEffect(() => {
    const { keys, allMissing } = computeLockedOrder(
      results,
      useLiveStore.getState().books,
      priceSort,
    );
    lockedWithoutPricesRef.current = allMissing;
    setOrderedKeys(keys);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchGen, priceSort]);

  // C31 + N25: If initial lock ran on cold start while all rows had missing prices (-1),
  // automatically re-lock once as soon as real prices arrive via REST or first WS book frame.
  useEffect(() => {
    if (!lockedWithoutPricesRef.current || results.length === 0) return;
    const tryRelock = (snapBooks: Record<string, import("../lib/types").OrderBook>) => {
      if (!lockedWithoutPricesRef.current) return false;
      if (results.some((r) => sortPriceOf(r, snapBooks) >= 0)) {
        const { keys } = computeLockedOrder(results, snapBooks, priceSort);
        lockedWithoutPricesRef.current = false;
        setOrderedKeys(keys);
        return true;
      }
      return false;
    };
    if (tryRelock(useLiveStore.getState().books)) return;
    const unsub = useLiveStore.subscribe((s) => {
      if (tryRelock(s.books)) unsub();
    });
    return unsub;
  }, [results, priceSort]);

  const orderedResults = useMemo(
    () => applyLockedOrder(results, orderedKeys),
    [results, orderedKeys],
  );

  const prevVenueErrors = useRef<Map<string, string | null> | null>(null);
  useEffect(() => {
    if (!venueStatus) return;
    const cur = new Map(
      venueStatus.venues.map((v) => [v.exchangeId, v.error ?? null] as const),
    );
    const prev = prevVenueErrors.current;
    prevVenueErrors.current = cur;
    if (prev == null) return;
    for (const [id, err] of cur) {
      if (err != null && prev.get(id) !== err) {
        toast.error(`${venueName(id)} 拉取失败：${err}`);
      }
    }
  }, [venueStatus, venueName]);

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  useLayoutEffect(() => {
    register("data", {
      left: (
        <>
          <RefreshButton onClick={onRefresh} loading={refreshing} />
          <Button variant="secondary" size="md" onClick={clearSearch}>
            重置
          </Button>
        </>
      ),
    });
    return () => unregister("data");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, refreshing, onRefresh, clearSearch]);

  const recordRecent = useCallback((raw: string) => {
    const q = raw.trim().toUpperCase();
    if (!q) return;
    setRecentQueries((prev) => {
      const next = [q, ...prev.filter((x) => x.toUpperCase() !== q)].slice(0, 6);
      try {
        localStorage.setItem(RECENT_KEY, JSON.stringify(next));
      } catch {
        // ignore
      }
      return next;
    });
  }, []);

  const submitSearch = useCallback(
    (override?: string) => {
      const target = (override ?? query).trim();
      if (!target) return;
      recordRecent(target);
      searchNow(override);
    },
    [query, recordRecent, searchNow],
  );

  const headers: React.ReactNode[] = [
    "交易所",
    "标的",
    <button
      key="price-sort"
      type="button"
      onClick={() => setPriceSort((d) => (d === "desc" ? "asc" : "desc"))}
      className="inline-flex items-center gap-1 text-xs font-medium text-ds-text-2 hover:text-ds-text-1 transition-colors ds-focus-ring rounded-ds-xs"
    >
      <span>标记价</span>
      <Icon name={priceSort === "desc" ? "arrow-down" : "arrow-up"} size={12} />
    </button>,
    "买/卖",
    "资金费 / 年化",
    "杠杆",
  ];

  return (
    <div>
      <div className="flex items-center gap-2 mb-2">
        <div className="flex-1 min-w-0">
          <Input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                if (query.trim()) submitSearch();
                else clearSearch();
              }
            }}
            placeholder="输入 BTC、ETH、SOL、NVDA 等标的名称"
          />
        </div>
        <Button onClick={() => submitSearch()} disabled={!query.trim()} className="shrink-0">
          搜索
        </Button>
        <div className="w-48 shrink-0">
          <MultiSelectDropdown
            options={(schemas ?? []).map((e) => ({ value: e.id, label: e.name }))}
            values={checked}
            onChange={setChecked}
            label="交易所"
          />
        </div>
      </div>
      {recentQueries.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 mb-3">
          <span className="text-xs text-ds-text-3">最近：</span>
          {recentQueries.map((item) => (
            <button
              key={item}
              type="button"
              onClick={() => submitSearch(item)}
              className="h-5 px-2 rounded-ds-xs border border-ds-line bg-ds-panel text-xs text-ds-text-2 hover:text-ds-text-1 hover:border-ds-control-line hover:bg-ds-hover transition-colors ds-focus-ring"
            >
              {item}
            </button>
          ))}
        </div>
      )}

      {!searched && !searching ? (
        <PageState empty>输入 BTC、ETH、SOL、NVDA 等标的名称，查询 6 所实时对比数据。</PageState>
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
          <DataTable headers={headers} minWidth={680} colWidths={COL_WIDTHS}>
            {marketRowNodes({
              rows: orderedResults,
              expandedKey,
              onToggle: (key) => setExpandedKey((cur) => (cur === key ? null : key)),
              venueName,
            })}
          </DataTable>
        </div>
      )}
    </div>
  );
}
