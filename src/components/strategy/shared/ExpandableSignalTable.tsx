import { Fragment, useState, type ReactNode } from "react";

export interface SignalTableColumn<T> {
  key: string;
  header: string;
  widthClass?: string;
  render: (row: T) => ReactNode;
}

interface ExpandableSignalTableProps<T> {
  rows: T[];
  rowKey: (row: T) => string;
  columns: SignalTableColumn<T>[];
  renderExpanded: (row: T) => ReactNode;
  emptyText?: string;
}

/**
 * Shared left-aligned expandable signal table for pair & rotation signal views.
 */
export function ExpandableSignalTable<T>({
  rows,
  rowKey,
  columns,
  renderExpanded,
  emptyText = "暂无信号数据",
}: ExpandableSignalTableProps<T>) {
  const [expandedKey, setExpandedKey] = useState<string | null>(null);

  if (rows.length === 0) {
    return (
      <div className="rounded-ds-md border border-ds-border bg-ds-panel-2 px-4 py-6 text-left text-xs text-ds-text-2">
        {emptyText}
      </div>
    );
  }

  return (
    <div className="overflow-x-auto rounded-ds-md border border-ds-border">
      <table className="w-full table-fixed border-collapse text-left text-xs">
        <thead className="bg-ds-panel-2 text-ds-text-2">
          <tr>
            {columns.map((col) => (
              <th
                key={col.key}
                className={`border-b border-ds-border px-3 py-2 text-left font-medium ${col.widthClass ?? ""}`}
              >
                {col.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const key = rowKey(row);
            const open = expandedKey === key;
            return (
              <Fragment key={key}>
                <tr
                  onClick={() => setExpandedKey(open ? null : key)}
                  className="cursor-pointer border-b border-ds-border/60 transition-colors hover:bg-ds-panel-2/70"
                >
                  {columns.map((col) => (
                    <td key={col.key} className="truncate px-3 py-2 text-left tabular-nums">
                      {col.render(row)}
                    </td>
                  ))}
                </tr>
                {open && (
                  <tr className="border-b border-ds-border bg-ds-panel-2/40">
                    <td colSpan={columns.length} className="px-3 py-2.5 text-left">
                      {renderExpanded(row)}
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
