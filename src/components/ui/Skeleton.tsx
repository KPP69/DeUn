
export type SkeletonProps = {
  className?: string;
};

/** Lightweight skeleton block; freezes automatically under prefers-reduced-motion. */
export function Skeleton({ className = "h-4 w-full" }: SkeletonProps) {
  return (
    <span
      aria-hidden="true"
      className={`block bg-ds-panel-2 animate-pulse rounded-ds-xs ${className}`}
    />
  );
}

export type TableSkeletonProps = {
  rows?: number;
  cols?: number;
  colWidths?: (number | string | undefined)[];
};

/** Table-shaped skeleton loader for initial page/table data loading (CLS < 0.1). */
export function TableSkeleton({ rows = 5, cols = 6, colWidths }: TableSkeletonProps) {
  return (
    <div
      aria-busy="true"
      aria-label="加载中"
      className="bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card overflow-hidden"
    >
      <table className={`w-full ${colWidths ? "table-fixed" : ""}`}>
        {colWidths && (
          <colgroup>
            {colWidths.map((w, i) => (
              <col key={i} style={w != null ? { width: w } : undefined} />
            ))}
          </colgroup>
        )}
        <thead>
          <tr className="border-b border-ds-line-strong">
            {Array.from({ length: cols }).map((_, j) => (
              <th key={j} className="px-2.5 py-2.5">
                <Skeleton className="h-3 w-14" />
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {Array.from({ length: rows }).map((_, i) => (
            <tr key={i} className="h-9 border-t border-ds-line">
              {Array.from({ length: cols }).map((_, j) => (
                <td key={j} className="px-2.5 py-2">
                  <Skeleton className={j === 0 ? "h-3.5 w-20" : "h-3.5 w-16"} />
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default Skeleton;
