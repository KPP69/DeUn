import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { useToastStore } from "../useToastStore";

const MAX_TOAST_QUEUE = 20;

type ToastOp =
  | { type: "push"; kind: "error" | "warn"; message: string }
  | { type: "dismissVisible"; index: number }
  | { type: "doubleDismissVisible"; index: number }
  | { type: "dismissUnknown"; id: number };

const opArb: fc.Arbitrary<ToastOp> = fc.oneof(
  fc.record({
    type: fc.constant("push" as const),
    kind: fc.constantFrom("error" as const, "warn" as const),
    message: fc.string({ minLength: 1, maxLength: 32 }),
  }),
  fc.record({
    type: fc.constant("dismissVisible" as const),
    index: fc.integer({ min: 0, max: 4 }),
  }),
  fc.record({
    type: fc.constant("doubleDismissVisible" as const),
    index: fc.integer({ min: 0, max: 4 }),
  }),
  fc.record({
    type: fc.constant("dismissUnknown" as const),
    id: fc.integer({ min: 900_000, max: 999_999 }),
  }),
);

describe("useToastStore state-machine property tests", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    useToastStore.setState({ toasts: [], queue: [] });
  });

  afterEach(() => {
    vi.clearAllTimers();
    vi.useRealTimers();
    useToastStore.setState({ toasts: [], queue: [] });
  });

  it("maintains toasts.length <= 3, queue.length <= 20, active/queued dedup, FIFO promotion, and idempotent double-dismiss", () => {
    fc.assert(
      fc.property(fc.array(opArb, { minLength: 1, maxLength: 60 }), (ops) => {
        vi.clearAllTimers();
        useToastStore.setState({ toasts: [], queue: [] });

        // Reference model
        let modelVisible: { id: number; kind: "error" | "warn"; message: string }[] = [];
        let modelQueue: { id: number; kind: "error" | "warn"; message: string }[] = [];
        const modelDismissed = new Set<number>();
        const modelEvicted = new Set<number>();
        const allPushed: number[] = [];

        for (const op of ops) {
          const sBefore = useToastStore.getState();
          if (op.type === "push") {
            const beforeIds = new Set([
              ...sBefore.toasts.map((t) => t.id),
              ...sBefore.queue.map((t) => t.id),
            ]);
            const isDup =
              modelVisible.some((t) => t.kind === op.kind && t.message === op.message) ||
              modelQueue.some((t) => t.kind === op.kind && t.message === op.message);

            sBefore.push(op.kind, op.message);
            const sAfter = useToastStore.getState();
            const afterAll = [...sAfter.toasts, ...sAfter.queue];
            const added = afterAll.filter((t) => !beforeIds.has(t.id));

            if (isDup) {
              expect(added).toHaveLength(0);
            } else {
              expect(added).toHaveLength(1);
              const newItem = { id: added[0].id, kind: op.kind, message: op.message };
              allPushed.push(newItem.id);
              if (modelVisible.length < 3) {
                modelVisible.push(newItem);
              } else {
                modelQueue.push(newItem);
                while (modelQueue.length > MAX_TOAST_QUEUE) {
                  const evicted = modelQueue.shift()!;
                  modelEvicted.add(evicted.id);
                }
              }
            }
          } else if (op.type === "dismissVisible" || op.type === "doubleDismissVisible") {
            if (sBefore.toasts.length > 0) {
              const targetIdx = op.index % sBefore.toasts.length;
              const targetId = sBefore.toasts[targetIdx].id;

              sBefore.dismiss(targetId);
              const snapAfterFirst = {
                toasts: useToastStore.getState().toasts.map((t) => t.id),
                queue: useToastStore.getState().queue.map((t) => t.id),
              };

              // Update reference model: remove targetId, promote queue[0] FIFO
              modelVisible = modelVisible.filter((t) => t.id !== targetId);
              modelDismissed.add(targetId);
              if (modelQueue.length > 0) {
                modelVisible.push(modelQueue.shift()!);
              }

              if (op.type === "doubleDismissVisible") {
                // Second dismiss of the same ID must be a strict no-op
                useToastStore.getState().dismiss(targetId);
                expect(useToastStore.getState().toasts.map((t) => t.id)).toEqual(snapAfterFirst.toasts);
                expect(useToastStore.getState().queue.map((t) => t.id)).toEqual(snapAfterFirst.queue);
              }
            }
          } else if (op.type === "dismissUnknown") {
            const snapBefore = {
              toasts: sBefore.toasts.map((t) => t.id),
              queue: sBefore.queue.map((t) => t.id),
            };
            sBefore.dismiss(op.id);
            expect(useToastStore.getState().toasts.map((t) => t.id)).toEqual(snapBefore.toasts);
            expect(useToastStore.getState().queue.map((t) => t.id)).toEqual(snapBefore.queue);
          }

          // Check invariants after every single transition
          const s = useToastStore.getState();
          expect(s.toasts.length).toBeLessThanOrEqual(3);
          expect(s.queue.length).toBeLessThanOrEqual(MAX_TOAST_QUEUE);
          expect(s.toasts.map((t) => t.id)).toEqual(modelVisible.map((t) => t.id));
          expect(s.queue.map((t) => t.id)).toEqual(modelQueue.map((t) => t.id));

          // Every accepted item is in exactly one state: live, dismissed, or queue-evicted
          const liveIds = [...s.toasts.map((t) => t.id), ...s.queue.map((t) => t.id)];
          expect(new Set(liveIds).size).toBe(liveIds.length);
          expect(liveIds.length + modelDismissed.size + modelEvicted.size).toBe(allPushed.length);
          for (const id of allPushed) {
            const states =
              Number(liveIds.includes(id)) +
              Number(modelDismissed.has(id)) +
              Number(modelEvicted.has(id));
            expect(states).toBe(1);
          }
        }
      }),
      { numRuns: 200 },
    );
  });

  it("auto-dismisses visible toasts after 3s and promotes queued items in FIFO order", () => {
    const store = useToastStore.getState();
    for (let i = 1; i <= 5; i++) {
      store.push("error", `msg-${i}`);
    }
    expect(useToastStore.getState().toasts.map((t) => t.message)).toEqual(["msg-1", "msg-2", "msg-3"]);
    expect(useToastStore.getState().queue.map((t) => t.message)).toEqual(["msg-4", "msg-5"]);

    vi.advanceTimersByTime(3000);
    expect(useToastStore.getState().toasts.map((t) => t.message)).toEqual(["msg-4", "msg-5"]);
    expect(useToastStore.getState().queue).toEqual([]);

    vi.advanceTimersByTime(3000);
    expect(useToastStore.getState().toasts).toEqual([]);
    expect(useToastStore.getState().queue).toEqual([]);
  });
});
