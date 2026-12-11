import React from "react";

/** Dashed empty-state panel used by standalone non-table empty/error views. */
export default function EmptyState({ children }: { children: React.ReactNode }) {
  return (
    <div className="border border-dashed border-ds-line rounded-ds-md p-8 text-[13px] text-ds-text-3 text-center">
      {children}
    </div>
  );
}
