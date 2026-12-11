import type { ReactNode } from "react";
import Button from "./ui/Button";
import Icon from "./ui/Icon";
import Skeleton from "./ui/Skeleton";
import Spinner from "./ui/Spinner";
import { EmptyState } from "./ui";

/**
 * The three page states: loading / error / empty. First matching
 * state wins.
 * - `inline`: renders borderless inline skeleton / error / empty rows
 *   for use inside existing panels (prevents card-in-card nesting).
 * - `skeleton`: renders skeleton placeholder lines instead of a spinner
 *   for initial content loading.
 */
export default function PageState({
  loading,
  error,
  empty,
  loadingText,
  onRetry,
  action,
  inline = false,
  skeleton = false,
  skeletonRows = 3,
  children,
}: {
  loading?: boolean;
  error?: string | null;
  empty?: boolean;
  loadingText?: string;
  onRetry?: () => void;
  action?: ReactNode;
  inline?: boolean;
  skeleton?: boolean;
  skeletonRows?: number;
  children?: ReactNode;
}) {
  if (loading) {
    if (inline) {
      return (
        <div
          className="space-y-2 py-1"
          aria-busy="true"
          aria-label={loadingText ?? "加载中…"}
        >
          {Array.from({ length: skeletonRows }, (_, i) => (
            <Skeleton
              key={i}
              className={`h-4 ${i === skeletonRows - 1 ? "w-2/3" : "w-full"}`}
            />
          ))}
        </div>
      );
    }
    if (skeleton) {
      return (
        <div
          className="bg-ds-panel border border-ds-line rounded-ds-md p-4 space-y-2.5"
          aria-busy="true"
          aria-label={loadingText ?? "加载中…"}
        >
          {Array.from({ length: skeletonRows }, (_, i) => (
            <Skeleton
              key={i}
              className={`h-4 ${i === 0 ? "w-1/3" : i === skeletonRows - 1 ? "w-2/3" : "w-full"}`}
            />
          ))}
        </div>
      );
    }
    return (
      <EmptyState>
        <span className="inline-flex items-center gap-2 text-ds-text-2">
          <Spinner />
          {loadingText ?? "加载中…"}
        </span>
      </EmptyState>
    );
  }
  if (error) {
    if (inline) {
      return (
        <div className="flex items-center gap-2 py-1 text-xs text-ds-down">
          <Icon name="alert-circle" size={14} className="shrink-0" />
          <span className="min-w-0 flex-1">{error}</span>
          {onRetry && (
            <Button variant="secondary" size="sm" onClick={onRetry}>
              重试
            </Button>
          )}
        </div>
      );
    }
    return (
      <EmptyState>
        <span className="inline-flex items-center justify-center gap-1.5 text-ds-down">
          <Icon name="alert-circle" size={14} className="shrink-0" />
          <span>{error}</span>
        </span>
        {onRetry && (
          <span className="mt-3 block">
            <Button variant="secondary" size="sm" onClick={onRetry}>
              重试
            </Button>
          </span>
        )}
      </EmptyState>
    );
  }
  if (empty) {
    if (inline) {
      return (
        <div className="flex items-center gap-2 py-2 text-xs text-ds-text-3">
          <span>{children}</span>
          {action}
        </div>
      );
    }
    return (
      <EmptyState>
        {children}
        {action && <span className="mt-3 block">{action}</span>}
      </EmptyState>
    );
  }
  return <>{children}</>;
}
