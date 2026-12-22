import { useCallback, useState } from "react";

/**
 * Per-key async action state hook (complements `useAsyncAction` for list/table rows).
 * Tracks in-flight key IDs and latest error so concurrent row actions never collide.
 */
export function useKeyedAction() {
  const [busyKeys, setBusyKeys] = useState<Record<string, boolean>>({});
  const [error, setError] = useState<string | null>(null);

  const run = useCallback(async <T,>(key: string, fn: () => Promise<T>): Promise<T | undefined> => {
    setBusyKeys((prev) => ({ ...prev, [key]: true }));
    setError(null);
    try {
      return await fn();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
      return undefined;
    } finally {
      setBusyKeys((prev) => {
        if (!prev[key]) return prev;
        const next = { ...prev };
        delete next[key];
        return next;
      });
    }
  }, []);

  const isBusy = useCallback((key: string) => Boolean(busyKeys[key]), [busyKeys]);
  const clearError = useCallback(() => setError(null), []);

  return { run, isBusy, busyKeys, error, clearError };
}
