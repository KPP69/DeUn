import { useCallback, useRef, useState } from "react";
import { toast } from "../store/useToastStore";

/**
 * Single-active-key async action hook with synchronous ref guard (prevents rapid
 * double-click races on row toggles, deletes, and analysis triggers).
 */
export function useSingleKeyAction() {
  const [activeKey, setActiveKey] = useState<string | null>(null);
  const activeRef = useRef<string | null>(null);

  const run = useCallback(async <T,>(key: string, fn: () => Promise<T>): Promise<T | null> => {
    if (activeRef.current) return null;
    activeRef.current = key;
    setActiveKey(key);
    try {
      return await fn();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      activeRef.current = null;
      setActiveKey(null);
    }
  }, []);

  const isActive = useCallback((key: string) => activeRef.current === key, []);

  return { activeKey, isActive, run };
}
