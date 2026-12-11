/**
 * Unified LIFO Escape stack for overlays (Modal, SelectDropdown,
 * MultiSelectDropdown, ConsoleDrawer) (N19).
 *
 * Pressing Escape closes ONLY the topmost registered overlay, so pressing
 * Escape inside a dropdown hosted inside a Modal never closes the Modal.
 */
type EscapeEntry = {
  id: number;
  handler: () => void;
};

let nextId = 1;
const stack: EscapeEntry[] = [];
let listening = false;

function onWindowKeyDown(e: KeyboardEvent) {
  if (e.key !== "Escape") return;
  const top = stack[stack.length - 1];
  if (!top) return;
  e.preventDefault();
  e.stopPropagation();
  top.handler();
}

function syncListener() {
  if (typeof window === "undefined") return;
  if (stack.length > 0 && !listening) {
    window.addEventListener("keydown", onWindowKeyDown, true);
    listening = true;
  } else if (stack.length === 0 && listening) {
    window.removeEventListener("keydown", onWindowKeyDown, true);
    listening = false;
  }
}

export function pushEscape(handler: () => void): () => void {
  const id = nextId++;
  stack.push({ id, handler });
  syncListener();
  return () => {
    const idx = stack.findIndex((x) => x.id === id);
    if (idx >= 0) stack.splice(idx, 1);
    syncListener();
  };
}

/** Pure helper for unit/property tests to inspect or trigger the stack. */
export function triggerTopEscape(): boolean {
  const top = stack[stack.length - 1];
  if (!top) return false;
  top.handler();
  return true;
}

export function escapeStackSize(): number {
  return stack.length;
}
