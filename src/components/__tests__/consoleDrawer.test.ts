import { describe, expect, it } from "vitest";
import { computeAnchoredScrollTop } from "../ConsoleDrawer";

describe("ConsoleDrawer viewport first-row anchoring", () => {
  it("keeps the anchored row pinned after head insertion", () => {
    const shown = [
      { seq: 105 },
      { seq: 104 },
      { seq: 103 },
      { seq: 102 },
      { seq: 101 },
    ];
    // Anchor row seq=102 was at index 1 previously, now at index 3, offset 14px.
    expect(computeAnchoredScrollTop(shown, 102, 14, 36)).toBe(3 * 36 + 14);
  });

  it("compensates accurately when a non-head item is inserted above the viewport", () => {
    const shown = [{ seq: 10 }, { seq: 9 }, { seq: 8 }, { seq: 7 }, { seq: 6 }];
    expect(computeAnchoredScrollTop(shown, 7, 8, 36)).toBe(3 * 36 + 8);
  });

  it("compensates accurately when rows above the viewport are evicted", () => {
    const shown = [{ seq: 500 }, { seq: 498 }, { seq: 497 }, { seq: 496 }];
    expect(computeAnchoredScrollTop(shown, 497, 20, 36)).toBe(2 * 36 + 20);
  });

  it("returns null when anchor is null or anchored row was evicted", () => {
    const shown = [{ seq: 10 }, { seq: 9 }];
    expect(computeAnchoredScrollTop(shown, null, 12, 36)).toBeNull();
    expect(computeAnchoredScrollTop(shown, 1, 12, 36)).toBeNull();
  });
});
