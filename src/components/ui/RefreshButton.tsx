import React from "react";
import Button from "./Button";
import Icon from "./Icon";

/** Plain secondary md refresh button matching all toolbar buttons (h-8, 13px). */
export default function RefreshButton({
  onClick,
  loading = false,
  disabled = false,
  size = "md",
}: {
  onClick: () => void;
  loading?: boolean;
  disabled?: boolean;
  size?: "sm" | "md";
}) {
  return (
    <Button
      variant="secondary"
      size={size}
      onClick={onClick}
      disabled={disabled || loading}
      aria-busy={loading || undefined}
    >
      <span className="inline-flex items-center gap-1.5">
        <Icon name="refresh" size={14} className={loading ? "animate-spin" : ""} />
        刷新
      </span>
    </Button>
  );
}
