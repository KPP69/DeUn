// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readFileSync } from "node:fs";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { dirname, resolve } from "node:path";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { initialPageFromHash } from "../store/useAppStore";

const SRC_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

describe("Wave 10 regression gates", () => {
  it("App.tsx never allocates a fresh array literal inside a Zustand selector", () => {
    const src = readFileSync(resolve(SRC_ROOT, "App.tsx"), "utf8");
    expect(src).not.toMatch(/useStrategyStore\([^)]*\?\?\s*\[\]/);
  });

  it("PositionsSection.tsx passes selfOnly=true on group cards and uses valid rounded-ds-xs", () => {
    const src = readFileSync(
      resolve(SRC_ROOT, "components/trading/PositionsSection.tsx"),
      "utf8",
    );
    expect(src).not.toContain("rounded-xs");
    expect(src).not.toMatch(/toggleKeyDown\(e,\s*onToggle\)/);
    expect(src).toMatch(/toggleKeyDown\(e,\s*onToggle,\s*true\)/);
  });

  it("initialPageFromHash parses valid hash routes and defaults to trading", () => {
    const prev = typeof window !== "undefined" ? window.location.hash : "";
    const hasWin = typeof window !== "undefined";
    if (!hasWin) {
      expect(initialPageFromHash()).toBe("trading");
      return;
    }
    try {
      window.location.hash = "#/strategy";
      expect(initialPageFromHash()).toBe("strategy");
      window.location.hash = "#/unknown";
      expect(initialPageFromHash()).toBe("trading");
    } finally {
      window.location.hash = prev;
    }
  });
});
