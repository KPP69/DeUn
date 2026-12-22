import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { useToastStore } from "../useToastStore";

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

  it("maintains toasts.length <= 3, FIFO promotion, zero lost items, and idempotent double-dismiss", () => {
    fc.assert(
      fc.property(fc.array(opArb, { minLength: 1, maxLength: 60 }), (ops) => {
        vi.clearAllTimers();
        useToastStore.setState({ toasts: [], queue: [] });

        // Reference model
        let modelVisible: number[] = [];
        let modelQueue: number[] = [];
        const modelDismissed = new Set<number>();
        const allPushed: number[] = [];

        for (const op of ops) {
          const sBefore = useToastStore.getState();
          if (op.type === "push") {
            const beforeIds = new Set([
              ...sBefore.toasts.map((t) => t.id),
              ...sBefore.queue.map((t) => t.id),
            ]);
            sBefore.push(op.kind, op.message);
            const sAfter = useToastStore.getState();
            const afterAll = [...sAfter.toasts, ...sAfter.queue];
            const added = afterAll.filter((t) => !beforeIds.has(t.id));
            expect(added).toHaveLength(1);
            const newId = added[0].id;
            allPushed.push(newId);
            if (modelVisible.length < 3) {
              modelVisible.push(newId);
            } else {
              modelQueue.push(newId);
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
              modelVisible = modelVisible.filter((id) => id !== targetId);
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
          expect(s.toasts.map((t) => t.id)).toEqual(modelVisible);
          expect(s.queue.map((t) => t.id)).toEqual(modelQueue);

          // Zero lost items & no duplicates
          const liveIds = [...s.toasts.map((t) => t.id), ...s.queue.map((t) => t.id)];
          expect(new Set(liveIds).size).toBe(liveIds.length);
          expect(liveIds.length + modelDismissed.size).toBe(allPushed.length);
          for (const id of allPushed) {
            const inLive = liveIds.includes(id);
            const inDismissed = modelDismissed.has(id);
            expect(inLive !== inDismissed).toBe(true);
          }
        }
      }),
      { numRuns: 100 },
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
