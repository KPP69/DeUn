import { useCallback, useRef, useState } from "react";

export type AsyncActionOptions<R> = {
  onSuccess?: (result: R) => void;
  onError?: (err: unknown) => void;
};

/**
 * Single-flight async action hook with synchronous ref re-entry guard.
 */
export function useAsyncAction<A extends unknown[], R>(
  fn: (...args: A) => Promise<R>,
  options?: AsyncActionOptions<R>,
) {
  const [busy, setBusy] = useState(false);
  const busyRef = useRef(false);
  const fnRef = useRef(fn);
  fnRef.current = fn;
  const optRef = useRef(options);
  optRef.current = options;

  const run = useCallback(async (...args: A): Promise<R | undefined> => {
    if (busyRef.current) return undefined;
    busyRef.current = true;
    setBusy(true);
    try {
      const result = await fnRef.current(...args);
      optRef.current?.onSuccess?.(result);
      return result;
    } catch (err) {
      optRef.current?.onError?.(err);
      return undefined;
    } finally {
      busyRef.current = false;
      setBusy(false);
    }
  }, []);

  return { run, busy, busyRef };
}
