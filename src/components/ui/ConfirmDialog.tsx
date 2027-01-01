import React, { useEffect, useRef, useState } from "react";
import Button from "./Button";
import Modal from "./Modal";
import { toast } from "../../store/useToastStore";

/** Unified second-confirmation dialog (never window.confirm). While
 * the confirm handler runs, both buttons are disabled (the confirm
 * button shows its loading spinner). */
export default function ConfirmDialog({
  open,
  title,
  message,
  confirmText = "确认删除",
  cancelText = "取消",
  tone = "danger",
  onConfirm,
  onCancel,
}: {
  open: boolean;
  title: string;
  message: React.ReactNode;
  confirmText?: string;
  cancelText?: string;
  tone?: "danger" | "primary";
  onConfirm: () => void | Promise<void>;
  onCancel: () => void;
}) {
  const [busy, setBusy] = useState(false);
  const busyRef = useRef(false);
  const confirmGenRef = useRef(0);

  useEffect(() => {
    if (!open) {
      confirmGenRef.current += 1;
      busyRef.current = false;
      setBusy(false);
    }
  }, [open]);

  const confirm = async () => {
    if (busyRef.current) return;
    const gen = ++confirmGenRef.current;
    busyRef.current = true;
    setBusy(true);
    try {
      await onConfirm();
    } catch (err) {
      console.error(err);
      toast.error(err instanceof Error ? err.message : String(err));
    } finally {
      if (confirmGenRef.current === gen) {
        busyRef.current = false;
        setBusy(false);
      }
    }
  };
  return (
    <Modal
      open={open}
      title={title}
      onClose={() => {
        if (!busyRef.current) onCancel();
      }}
      size="sm"
      footer={
        <>
          <Button variant="secondary" onClick={onCancel} disabled={busy}>
            {cancelText}
          </Button>
          <Button
            variant={tone === "danger" ? "danger-solid" : "primary"}
            onClick={confirm}
            loading={busy}
          >
            {confirmText}
          </Button>
        </>
      }
    >
      {message != null && message !== "" ? (
        <div className="text-[13px] text-ds-text-2 pb-2">{message}</div>
      ) : null}
    </Modal>
  );
}
