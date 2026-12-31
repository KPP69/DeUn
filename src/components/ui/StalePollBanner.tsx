import Button from "./Button";

/**
 * Reusable stale-poll warning banner shown above preserved table rows when a
 * background refresh fails.
 */
export default function StalePollBanner({
  error,
  onRetry,
  prefix = "刷新暂时失败（保留上次数据）：",
}: {
  error: string;
  onRetry: () => void;
  prefix?: string;
}) {
  return (
    <div className="mb-2 flex items-center justify-between gap-2 rounded-ds-md border border-ds-warn/50 bg-ds-warn/10 px-3 py-1.5 text-xs text-ds-warn">
      <span className="min-w-0 flex-1 truncate" title={`${prefix}${error}`}>
        {prefix}
        {error}
      </span>
      <Button size="sm" variant="secondary" onClick={onRetry}>
        重试
      </Button>
    </div>
  );
}
