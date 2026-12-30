import { useEffect, useRef, useState } from "react";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { toast } from "../store/useToastStore";

export const EXIT_CONFIRM_DIALOG = {
  title: "确认退出DeUn吗？",
  confirmText: "确认",
  cancelText: "取消",
  tone: "danger" as const,
};

function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

export function attachWindowCloseGuard(
  allowCloseRef: { current: boolean },
  onRequestConfirm: () => void,
): () => void {
  if (!isTauriRuntime()) return () => {};
  let disposed = false;
  let unlisten: (() => void) | undefined;
  void getCurrentWindow()
    .onCloseRequested((event) => {
      if (allowCloseRef.current) return;
      event.preventDefault();
      onRequestConfirm();
    })
    .then((fn) => {
      if (disposed) {
        fn();
      } else {
        unlisten = fn;
      }
    })
    .catch((err) => {
      console.error(err);
      toast.error(err instanceof Error ? err.message : String(err));
    });
  return () => {
    disposed = true;
    unlisten?.();
  };
}

export async function confirmWindowClose(
  allowCloseRef: { current: boolean },
): Promise<void> {
  allowCloseRef.current = true;
  try {
    await getCurrentWindow().destroy();
  } catch (err) {
    allowCloseRef.current = false;
    throw err;
  }
}

export function useWindowCloseGuard() {
  const [closeConfirmOpen, setCloseConfirmOpen] = useState(false);
  const allowCloseRef = useRef(false);

  useEffect(() => {
    return attachWindowCloseGuard(allowCloseRef, () => {
      setCloseConfirmOpen(true);
    });
  }, []);

  const cancelClose = () => setCloseConfirmOpen(false);
  const confirmClose = async () => {
    await confirmWindowClose(allowCloseRef);
  };

  return { closeConfirmOpen, cancelClose, confirmClose };
}
