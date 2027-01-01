import { describe, expect, it } from "vitest";
import fc from "fast-check";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readdirSync, readFileSync } from "node:fs";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { join, relative } from "node:path";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { fileURLToPath } from "node:url";
import { originLabel } from "../hooks/useTradingData";
import { KIND_LABEL, REASON_LABEL } from "../components/trading/StrategyRecordsSection";

function stripRustTestCode(src: string): string {
  // Strip #[cfg(test)] items (both single-statement items like `#[cfg(test)] use ...;`
  // and `#[cfg(test)] mod tests { ... }` blocks) without truncating production code
  // that follows an inline `#[cfg(test)]` import or helper.
  let out = "";
  let i = 0;
  const n = src.length;
  while (i < n) {
    if (src.startsWith("#[cfg(test)]", i)) {
      let j = i + "#[cfg(test)]".length;
      while (j < n && /\s/.test(src[j])) j++;
      // Skip stacked attributes like #[allow(...)]
      while (j < n && src.startsWith("#[", j)) {
        let b = 0;
        while (j < n) {
          if (src[j] === "[") b++;
          else if (src[j] === "]") {
            b--;
            if (b === 0) {
              j++;
              break;
            }
          }
          j++;
        }
        while (j < n && /\s/.test(src[j])) j++;
      }
      // Advance until matching `{ ... }` block or `;` statement terminator
      let braceDepth = 0;
      let sawBrace = false;
      while (j < n) {
        const ch = src[j];
        if (ch === "/" && src[j + 1] === "/") {
          while (j < n && src[j] !== "\n") j++;
          continue;
        }
        if (ch === "/" && src[j + 1] === "*") {
          j += 2;
          let depth = 1;
          while (j < n && depth > 0) {
            if (src[j] === "/" && src[j + 1] === "*") {
              depth++;
              j += 2;
            } else if (src[j] === "*" && src[j + 1] === "/") {
              depth--;
              j += 2;
            } else {
              j++;
            }
          }
          continue;
        }
        if (ch === '"') {
          j++;
          while (j < n && src[j] !== '"') {
            if (src[j] === "\\") j++;
            j++;
          }
          j++;
          continue;
        }
        if (ch === "{") {
          braceDepth++;
          sawBrace = true;
        } else if (ch === "}") {
          braceDepth--;
          if (sawBrace && braceDepth === 0) {
            j++;
            break;
          }
        } else if (ch === ";" && !sawBrace) {
          j++;
          break;
        }
        j++;
      }
      i = j;
      continue;
    }
    out += src[i];
    i++;
  }
  return out;
}

describe("Frontend repo-wide static & design gates", () => {
  it("prop_ui_enum_labels_total_chinese: all known origins, strategy kinds, and close reasons map to Chinese", () => {
    const hasCjk = (s: string) => /[一-鿿]/.test(s);
    const knownReasons = Object.keys(REASON_LABEL);
    expect(knownReasons.length).toBeGreaterThanOrEqual(20);
    const knownKinds = ["spread", "rotation"];
    fc.assert(
      fc.property(
        fc.constantFrom("manual", "external", "strategy:abcdef123456", "protect:abcdef123456", "rescue:abcdef123456"),
        fc.constantFrom(...knownReasons),
        fc.constantFrom(...knownKinds),
        (origin, reason, kind) => {
          expect(hasCjk(originLabel(origin))).toBe(true);
          expect(hasCjk(REASON_LABEL[reason] ?? "")).toBe(true);
          expect(hasCjk(KIND_LABEL[kind] ?? "")).toBe(true);
        },
      ),
      { numRuns: 100 },
    );

    const themeSwitcherSrc: string = readFileSync(
      new URL("../components/ThemeSwitcher.tsx", import.meta.url),
      "utf-8",
    );
    const accountStoreSrc: string = readFileSync(
      new URL("../store/useAccountStore.ts", import.meta.url),
      "utf-8",
    );
    expect(themeSwitcherSrc).not.toContain("Obsidian Graphite");
    expect(themeSwitcherSrc).not.toContain("Refined Xuan Paper");
    expect(accountStoreSrc).not.toContain('source: "DeUn"');
  });

  it("prop_theme_tokens_contrast_bounds: both themes pass WCAG AA (>=4.5:1), dark text-1 stays low-glare [6.8, 8.8], and warm surfaces avoid pure white", () => {
    const css: string = readFileSync(new URL("../styles/tokens.css", import.meta.url), "utf-8");
    const parseBlock = (selector: string): Record<string, [number, number, number]> => {
      const idx = css.indexOf(selector);
      expect(idx).toBeGreaterThan(-1);
      const start = css.indexOf("{", idx);
      const end = css.indexOf("}", start);
      const body = css.slice(start + 1, end);
      const map: Record<string, [number, number, number]> = {};
      for (const m of body.matchAll(/(--ds-[a-z0-9-]+)\s*:\s*(\d+)\s+(\d+)\s+(\d+)\s*;/g)) {
        map[m[1]] = [Number(m[2]), Number(m[3]), Number(m[4])];
      }
      return map;
    };
    const relLum = ([r, g, b]: [number, number, number]) => {
      const toLin = (c: number) => {
        const s = c / 255;
        return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
      };
      return 0.2126 * toLin(r) + 0.7152 * toLin(g) + 0.0722 * toLin(b);
    };
    const contrast = (a: [number, number, number], b: [number, number, number]) => {
      const l1 = Math.max(relLum(a), relLum(b));
      const l2 = Math.min(relLum(a), relLum(b));
      return (l1 + 0.05) / (l2 + 0.05);
    };

    const dark = parseBlock(':root[data-theme="dark"]');
    const warm = parseBlock(':root[data-theme="warm"]');

    fc.assert(
      fc.property(
        fc.constantFrom("dark", "warm"),
        fc.constantFrom("--ds-text-1", "--ds-text-2", "--ds-text-3"),
        fc.constantFrom("--ds-bg", "--ds-panel", "--ds-panel-2"),
        (themeName, textKey, surfaceKey) => {
          const palette = themeName === "dark" ? dark : warm;
          const ratio = contrast(palette[textKey], palette[surfaceKey]);
          expect(ratio).toBeGreaterThanOrEqual(4.5);
          if (
            themeName === "dark" &&
            textKey === "--ds-text-1" &&
            (surfaceKey === "--ds-panel" || surfaceKey === "--ds-panel-2")
          ) {
            expect(ratio).toBeGreaterThanOrEqual(6.8);
            expect(ratio).toBeLessThanOrEqual(8.8);
          }
          if (themeName === "warm") {
            expect(relLum(palette[surfaceKey])).toBeLessThanOrEqual(0.88);
          }
        },
      ),
      { numRuns: 50 },
    );
  });

  it("static_font_size_scale_gate: no ad-hoc off-scale font sizes in src/", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walk(full, out);
        else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    const banned = /\btext-\[(?:10|10\.5|12\.5|15|17)px\]/;
    for (const file of walk(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/")) continue;
      const text: string = readFileSync(file, "utf8");
      expect(text, `off-scale font size forbidden in ${rel}`).not.toMatch(banned);
    }
  });

  it("static_ui_discipline_gate: no native <button>/<input>, toast.success, Unicode icons, or banned terms outside ui/", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walk(full, out);
        else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    for (const file of walk(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.startsWith("components/ui/") || rel.includes("__tests__/")) continue;
      const text: string = readFileSync(file, "utf8");
      expect(text, `native <button> forbidden outside ui/ in ${rel}`).not.toMatch(/<button\b/);
      expect(text, `native <input> forbidden outside ui/ in ${rel}`).not.toMatch(/<input\b/);
      expect(text, `toast.success forbidden in ${rel}`).not.toMatch(/toast\.success\b/);
      expect(text, `Unicode UI icon forbidden in ${rel}`).not.toMatch(/[▾▸▼▲►◄✓✗✕✖]/);
      expect(text, `banned terminology 选币/换币 in ${rel}`).not.toMatch(/选币|换币/);
      for (const m of text.matchAll(/<Button\b(?:=>|[^>])*>/g)) {
        expect(m[0], `!important color/border override on <Button> forbidden in ${rel}`).not.toMatch(
          /!(?:text|bg|border)-/,
        );
      }
      if (rel === "components/Toast.tsx") {
        expect(text, "Toast must not use top-[60px] overlay positioning").not.toContain("top-[60px]");
      }
    }
  });

  it("static_fixed_five_pages_gate: src/pages/ contains strictly the 5 canonical pages", () => {
    const pagesDir: string = fileURLToPath(new URL("../pages/", import.meta.url));
    const pages = readdirSync(pagesDir, { withFileTypes: true })
      .filter((e: { isFile: () => boolean; name: string }) => e.isFile() && e.name.endsWith(".tsx"))
      .map((e: { name: string }) => e.name)
      .sort();
    expect(pages).toEqual([
      "AccountPage.tsx",
      "DataPage.tsx",
      "StrategyPage.tsx",
      "SystemPage.tsx",
      "TradingPage.tsx",
    ]);
  });

  it("static_no_extra_drawer_gate: no Drawer components outside ConsoleDrawer and no non-ConsoleDrawer imports in pages", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walk(full, out);
        else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    for (const file of walk(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/")) continue;
      if (rel !== "components/ConsoleDrawer.tsx") {
        expect(rel, `new Drawer component forbidden: ${rel}`).not.toMatch(/Drawer[^/]*\.tsx?$/);
      }
      if (rel.startsWith("pages/")) {
        const text: string = readFileSync(file, "utf8");
        for (const m of text.matchAll(/import\s+[^;]*from\s+["']([^"']*Drawer[^"']*)["']/g)) {
          expect(m[1], `non-ConsoleDrawer import forbidden in ${rel}: ${m[1]}`).toMatch(/ConsoleDrawer$/);
        }
      }
    }
  });

  it("static_datatable_left_aligned_gate: components/ and pages/ never use text-right, justify-end (except Modal footer), or locked banned terms", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walk(full, out);
        else if (entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    const bannedTerms = /选币|选股|品种|交易对|中轴|孤腿追平|孤腿平仓|风控补平|救腿|试运行|\[私有WS\]|\[公共WS\]/;
    let checked = 0;
    for (const file of walk(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/")) continue;
      if (!rel.startsWith("components/") && !rel.startsWith("pages/")) continue;
      const text: string = readFileSync(file, "utf8");
      checked += 1;
      expect(text, `text-right forbidden in ${rel}`).not.toMatch(/\btext-right\b/);
      if (rel !== "components/ui/Modal.tsx") {
        expect(text, `justify-end forbidden in ${rel}`).not.toMatch(/\bjustify-end\b/);
      }
      expect(text, `locked banned term forbidden in ${rel}`).not.toMatch(bannedTerms);
    }
    expect(checked).toBeGreaterThanOrEqual(20);
  });

  it("static_canonical_7_venue_count_gate: UI and docs never mention stale 5/6 venue counts", () => {
    const repoRoot: string = fileURLToPath(new URL("../../", import.meta.url));
    const checkDirs = [join(repoRoot, "src"), join(repoRoot, "docs")];
    const checkFiles = [join(repoRoot, "README.md")];
    const walkFiles = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walkFiles(full, out);
        else if (/\.(ts|tsx|md)$/.test(entry.name)) out.push(full);
      }
      return out;
    };
    const banned = /(?:5|6)\s*(?:所|家)|五所|六所/;
    for (const dir of checkDirs) {
      for (const file of walkFiles(dir)) {
        checkFiles.push(file);
      }
    }
    for (const file of checkFiles) {
      const rel = relative(repoRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/")) continue;
      const text = readFileSync(file, "utf8");
      expect(text, `stale venue count in ${rel}`).not.toMatch(banned);
    }
  });

  it("static_topbar_button_size_gate: AppShell topbar and page-registered topbar Buttons/RefreshButtons never use size=\"sm\"", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const appShell: string = readFileSync(join(srcRoot, "components/AppShell.tsx"), "utf8");
    for (const m of appShell.matchAll(/<(?:Button|RefreshButton)\b(?:=>|[^>])*>/g)) {
      expect(m[0], `AppShell topbar button must not use size="sm": ${m[0]}`).not.toMatch(
        /\bsize="sm"/,
      );
    }
    const extractRegisterBlocks = (src: string): string[] => {
      const blocks: string[] = [];
      const startRe = /register\(\s*"[^"]+"\s*,\s*\{/g;
      for (const m of src.matchAll(startRe)) {
        let i = (m.index ?? 0) + m[0].indexOf("(");
        let depth = 0;
        for (; i < src.length; i++) {
          const ch = src[i];
          if (ch === "(") depth += 1;
          else if (ch === ")") {
            depth -= 1;
            if (depth === 0) {
              blocks.push(src.slice(m.index ?? 0, i + 1));
              break;
            }
          }
        }
      }
      return blocks;
    };
    const pagesDir: string = join(srcRoot, "pages");
    let checkedBlocks = 0;
    for (const entry of readdirSync(pagesDir, { withFileTypes: true })) {
      if (!entry.isFile() || !entry.name.endsWith(".tsx")) continue;
      const text: string = readFileSync(join(pagesDir, entry.name), "utf8");
      for (const block of extractRegisterBlocks(text)) {
        checkedBlocks += 1;
        for (const btn of block.matchAll(/<(?:Button|RefreshButton)\b(?:=>|[^>])*>/g)) {
          expect(
            btn[0],
            `topbar registered button in pages/${entry.name} must not use size="sm": ${btn[0]}`,
          ).not.toMatch(/\bsize="sm"/);
        }
      }
    }
    expect(checkedBlocks).toBeGreaterThanOrEqual(4);
  });

  it("static_retry_button_variant_gate: all 重试 Buttons must declare variant=\"secondary\" (never primary or omitted)", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walk(full, out);
        else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    let checked = 0;
    for (const file of walk(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/")) continue;
      const text: string = readFileSync(file, "utf8");
      let pos = 0;
      while (pos < text.length) {
        const start = text.indexOf("<Button", pos);
        if (start === -1) break;
        const nextCh = text[start + 7] ?? "";
        if (nextCh && !/[\s>/]/.test(nextCh)) {
          pos = start + 7;
          continue;
        }
        let i = start + 7;
        let braceDepth = 0;
        let inStr: string | null = null;
        for (; i < text.length; i++) {
          const ch = text[i];
          if (inStr) {
            if (ch === "\\") { i += 1; continue; }
            if (ch === inStr) inStr = null;
            continue;
          }
          if (ch === '"' || ch === "'" || ch === "`") { inStr = ch; continue; }
          if (ch === "{") braceDepth += 1;
          else if (ch === "}") braceDepth = Math.max(0, braceDepth - 1);
          else if (ch === ">" && braceDepth === 0) break;
        }
        if (i >= text.length) break;
        const attrs = text.slice(start + 7, i);
        if (attrs.trimEnd().endsWith("/")) {
          pos = i + 1;
          continue;
        }
        const closeIdx = text.indexOf("</Button>", i + 1);
        if (closeIdx === -1) break;
        const inner = text.slice(i + 1, closeIdx);
        const plain = inner.replace(/<[^>]+>/g, "").trim();
        if (plain === "重试") {
          checked += 1;
          expect(
            attrs,
            `重试 Button in ${rel} must explicitly declare variant="secondary"`,
          ).toMatch(/\bvariant="secondary"/);
        }
        pos = closeIdx + 9;
      }
    }
    expect(checked).toBeGreaterThanOrEqual(5);
  });

  it("static_ts_rust_ipc_bidirectional_parity_gate: TS invoke/listen names match Rust #[tauri::command], generate_handler![], and .emit() 1-to-1", () => {
    const repoRoot: string = fileURLToPath(new URL("../../", import.meta.url));
    const tauriTs: string = readFileSync(join(repoRoot, "src/lib/tauri.ts"), "utf8");
    const libRs: string = readFileSync(join(repoRoot, "src-tauri/src/lib.rs"), "utf8");
    const commandsDir: string = join(repoRoot, "src-tauri/src/commands");
    const rustSrcDir: string = join(repoRoot, "src-tauri/src");
    const walkRs = (dir: string): string[] => {
      const out: string[] = [];
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full = join(dir, entry.name);
        if (entry.isDirectory()) {
          out.push(...walkRs(full));
        } else if (entry.name.endsWith(".rs")) {
          out.push(full);
        }
      }
      return out;
    };

    // 1) Parse TS invoke("...") commands and listen("...") events from src/lib/tauri.ts
    const tsCommands = new Set<string>();
    for (const m of tauriTs.matchAll(/\binvoke(?:<[^>]*>)?\s*\(\s*"([a-z0-9_]+)"/g)) {
      tsCommands.add(m[1]);
    }
    const tsEvents = new Set<string>();
    for (const m of tauriTs.matchAll(/\blisten(?:<[^>]*>)?\s*\(\s*"([^"]+)"/g)) {
      tsEvents.add(m[1]);
    }

    // 2) Parse all #[tauri::command] functions from src-tauri/src/commands/*.rs
    const rustCommands = new Set<string>();
    for (const entry of readdirSync(commandsDir, { withFileTypes: true })) {
      if (!entry.isFile() || !entry.name.endsWith(".rs")) continue;
      const src: string = readFileSync(join(commandsDir, entry.name), "utf8");
      const prod = stripRustTestCode(src);
      for (const m of prod.matchAll(
        /#\[tauri::command\](?:\s*#\[[^\]]*\])*\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([a-z0-9_]+)/g,
      )) {
        rustCommands.add(m[1]);
      }
    }

    // 3) Parse registered commands in tauri::generate_handler![ ... ] in src-tauri/src/lib.rs
    const handlerMatch = libRs.match(/generate_handler!\s*\[([\s\S]*?)\]/);
    expect(handlerMatch, "generate_handler![] not found in src-tauri/src/lib.rs").not.toBeNull();
    const registeredCommands = new Set<string>();
    const handlerBody = (handlerMatch?.[1] ?? "").replace(/\/\/[^\n]*/g, "");
    for (const rawItem of handlerBody.split(",")) {
      const item = rawItem.trim();
      if (!item) continue;
      const fnName = item.split("::").pop()?.trim() ?? "";
      if (fnName) registeredCommands.add(fnName);
    }

    // 4) Parse .emit("...", ...) events across all src-tauri/src/**/*.rs (skipping #[cfg(test)])
    const rustEvents = new Set<string>();
    for (const file of walkRs(rustSrcDir)) {
      const src: string = readFileSync(file, "utf8");
      const prod = stripRustTestCode(src);
      for (const m of prod.matchAll(/\.emit\(\s*"([^"]+)"/g)) {
        rustEvents.add(m[1]);
      }
    }

    const sortedTsCmds = [...tsCommands].sort();
    const sortedRustCmds = [...rustCommands].sort();
    const sortedRegisteredCmds = [...registeredCommands].sort();
    expect(sortedTsCmds, "TS invoke() commands must match Rust #[tauri::command] 1-to-1").toEqual(
      sortedRustCmds,
    );
    expect(
      sortedRegisteredCmds,
      "generate_handler![] commands must match Rust #[tauri::command] 1-to-1",
    ).toEqual(sortedRustCmds);
    expect(sortedTsCmds.length).toBeGreaterThan(0);

    const sortedTsEvents = [...tsEvents].sort();
    const sortedRustEvents = [...rustEvents].sort();
    expect(sortedTsEvents, "TS listen() events must match Rust .emit() events 1-to-1").toEqual(
      sortedRustEvents,
    );
    expect(sortedTsEvents.length).toBeGreaterThan(0);
  });

  it("static_p1_p2_frontend_regression_gates: P1/P2 fixes, spread defaults sync, and safe formatting stay intact", () => {
    const repoRoot: string = fileURLToPath(new URL("../../", import.meta.url));
    const read = (rel: string): string => readFileSync(join(repoRoot, rel), "utf8");

    const accStore = read("src/store/useAccountStore.ts");
    expect(accStore).toContain("useLiveStore.getState().removeLive(id)");

    const liveStore = read("src/store/useLiveStore.ts");
    const hydrateIdx = liveStore.indexOf("hydrateLiveBatch:");
    const removeIdx = liveStore.indexOf("removeLive:", hydrateIdx);
    const hydrateBody = liveStore.slice(hydrateIdx, removeIdx);
    expect(hydrateBody).not.toContain("if (list.length === 0) return;");

    const protModal = read("src/components/trading/ProtectionModal.tsx");
    expect(protModal).toContain("selectReplaceableProtectionOrders");
    expect(protModal).toContain("isCancelConfirmed");

    const closeConfirm = read("src/components/trading/CloseConfirm.tsx");
    expect(closeConfirm).toContain("classifyCloseOutcome");

    const tradingHook = read("src/hooks/useTradingData.ts");
    expect(tradingHook).toContain("deriveVisiblePositions");
    expect(tradingHook).toContain("cancelingIds");
    expect(tradingHook).not.toContain("cancelingId,");

    const rotView = read("src/components/strategy/rotation/RotationSignalView.tsx");
    const jsxStart = rotView.indexOf("export default function RotationSignalView");
    const jsxBody = rotView.slice(jsxStart);
    expect(jsxBody).not.toContain(".toFixed(");
    expect(jsxBody).not.toContain(".toPrecision(");

    const typesTs = read("src/lib/types.ts");
    expect(typesTs).toContain("persistSec: 1,");
    expect(typesTs).toContain("legSlippageBps: 0,");
    expect(typesTs).toContain("hedgeSlippageBps: 20,");

    const docsStrats = read("docs/STRATEGIES.md");
    expect(docsStrats).toContain("persistSec`（默认 `1s`）");
    expect(docsStrats).toContain("legSlippageBps`（默认 `0 bps`，自动保护）");

    for (const editorRel of [
      "src/components/strategy/spread/SpreadStrategyEditor.tsx",
      "src/components/strategy/rotation/RotationStrategyEditor.tsx",
    ]) {
      const editorSrc = read(editorRel);
      expect(editorSrc, `${editorRel} must route edit identity through resolveStrategyEditTarget`).toContain(
        "resolveStrategyEditTarget(",
      );
      expect(editorSrc, `${editorRel} must submit ID via strategyTargetId`).toContain(
        "strategyTargetId(",
      );
      expect(editorSrc, `${editorRel} must never read instance?.id for save identity`).not.toContain(
        "instance?.id",
      );
    }
  });

  it("static_default_window_zero_horizontal_overflow_gate: min window equals 1280x800 and no grid/table exceeds 1060px net budget", () => {
    const repoRoot: string = fileURLToPath(new URL("../../", import.meta.url));
    const libRs: string = readFileSync(join(repoRoot, "src-tauri/src/lib.rs"), "utf-8");
    expect(libRs).toContain(".inner_size(1280.0, 800.0)");
    expect(libRs).toContain(".min_inner_size(1280.0, 800.0)");

    // Default 1280px - 160px expanded sidebar - 40px main px-5 - 2px border - 15px scrollbar = 1063px -> cap at 1060px.
    const DEFAULT_NET_BUDGET_PX = 1060;
    const indexCss: string = readFileSync(join(repoRoot, "src/index.css"), "utf-8");
    const posBlockMatch = indexCss.match(/\.pos-grid\s*\{([\s\S]*?)\}/);
    expect(posBlockMatch).not.toBeNull();
    const posBlock = posBlockMatch![1];
    const colsMatch = posBlock.match(/grid-template-columns\s*:([\s\S]*?);/);
    expect(colsMatch).not.toBeNull();
    const trackMins = Array.from(colsMatch![1].matchAll(/(?:minmax\(\s*)?(\d+)px/g)).map((m) =>
      Number(m[1]),
    );
    expect(trackMins.length).toBe(6);
    const gapMatch = posBlock.match(/(?:column-)?gap\s*:\s*(\d+)px/);
    const gapPx = gapMatch ? Number(gapMatch[1]) : 0;
    const minWMatch = posBlock.match(/min-width\s*:\s*(\d+)px/);
    const explicitMinW = minWMatch ? Number(minWMatch[1]) : 0;
    const rowPadPx = 32; // px-4 left+right
    const effectiveMinW = Math.max(
      trackMins.reduce((a, b) => a + b, 0) + gapPx * (trackMins.length - 1) + rowPadPx,
      explicitMinW,
    );
    expect(effectiveMinW).toBeLessThanOrEqual(DEFAULT_NET_BUDGET_PX);

    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) {
          if (entry.name !== "__tests__") walk(full, out);
        } else if (entry.name.endsWith(".tsx")) {
          out.push(full);
        }
      }
      return out;
    };
    for (const file of walk(srcRoot)) {
      const text: string = readFileSync(file, "utf-8");
      for (const m of text.matchAll(/minWidth=\{(\d+)\}/g)) {
        expect(Number(m[1]), `${relative(srcRoot, file)} DataTable minWidth exceeds 1280px budget`).toBeLessThanOrEqual(
          DEFAULT_NET_BUDGET_PX,
        );
      }
    }
  });

  it("static_close_reason_rust_to_ui_sync_gate: all Rust close_reason emitters are canonical short keys mapped in REASON_LABEL", () => {
    const repoRoot: string = fileURLToPath(new URL("../../", import.meta.url));
    const smRs: string = readFileSync(
      join(repoRoot, "src-tauri/src/strategy/rotation/state_machine.rs"),
      "utf-8",
    );
    const prodSm = stripRustTestCode(smRs);
    const emitted = new Set<string>();
    for (const m of prodSm.matchAll(
      /(?:StartClose|RecordCycle)\s*\{[\s\S]*?reason\s*:\s*"([^"]+)"\.into\(\)/g,
    )) {
      emitted.add(m[1]);
    }
    expect(emitted.size).toBeGreaterThanOrEqual(7);
    for (const key of emitted) {
      expect(key, `rotation state_machine emitted non-canonical close_reason: ${key}`).toMatch(
        /^[a-z0-9_]+$/,
      );
      expect(
        REASON_LABEL[key],
        `REASON_LABEL missing rotation close_reason key: ${key}`,
      ).toBeTruthy();
    }

    const spreadFiles = [
      "src-tauri/src/strategy/spread/engine.rs",
      "src-tauri/src/strategy/spread/auto_pool.rs",
      "src-tauri/src/strategy/rescue/mod.rs",
      "src-tauri/src/strategy/runtime/mod.rs",
    ];
    let spreadHits = 0;
    for (const rel of spreadFiles) {
      const src: string = stripRustTestCode(readFileSync(join(repoRoot, rel), "utf-8"));
      let fileHits = 0;
      for (const m of src.matchAll(
        /"(signal_close|signal_close_partial|auto_flat_reconcile|external_flat|orphan_flatten|manual_strategy_close)"/g,
      )) {
        fileHits++;
        spreadHits++;
        expect(REASON_LABEL[m[1]], `REASON_LABEL missing key ${m[1]} from ${rel}`).toBeTruthy();
      }
      // A8-4: Also reject any non-canonical Chinese close_reason passed to round-closing helpers.
      for (const m of src.matchAll(/close_open_round_if_external_flat\s*\([^)]*?"([^"\n]*[\u4e00-\u9fff][^"\n]*)"/g)) {
        expect.fail(`Non-canonical Chinese close_reason "${m[1]}" passed in ${rel}`);
      }
      if (rel.endsWith("spread/engine.rs")) {
        expect(fileHits, "spread/engine.rs must not be truncated by inline #[cfg(test)]").toBeGreaterThan(0);
      }
    }
    expect(spreadHits).toBeGreaterThan(0);
  });

  it("static_no_eslint_disable_gate: zero eslint-disable or exhaustive-deps suppressions in src/", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) {
          if (entry.name !== "__tests__") walk(full, out);
        } else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) {
          out.push(full);
        }
      }
      return out;
    };
    const hits: string[] = [];
    for (const file of walk(srcRoot)) {
      const text: string = readFileSync(file, "utf-8");
      if (text.includes("eslint-disable") || text.includes("react-hooks/exhaustive-deps")) {
        hits.push(relative(srcRoot, file));
      }
    }
    expect(hits, `found forbidden eslint-disable suppressions: ${hits.join(", ")}`).toEqual([]);
  });

  it("static_no_raw_tofixed_in_signal_views_gate: PairSignalPanel, RotationSignalView, and AnalyzePanel never call raw .toFixed( or .toPrecision(", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const files = [
      "components/strategy/PairSignalPanel.tsx",
      "components/strategy/rotation/RotationSignalView.tsx",
      "components/strategy/AnalyzePanel.tsx",
    ];
    for (const rel of files) {
      const text: string = readFileSync(join(srcRoot, rel), "utf8");
      expect(text, `raw .toFixed( forbidden in ${rel}`).not.toMatch(/\.toFixed\(/);
      expect(text, `raw .toPrecision( forbidden in ${rel}`).not.toMatch(/\.toPrecision\(/);
    }
  });

  it("static_trading_data_uses_pair_leases_gate: useTradingData uses shared useStrategyStore (backed by listStrategyPairs) and buildStrategyByLegMap", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const text: string = readFileSync(join(srcRoot, "hooks/useTradingData.ts"), "utf8");
    const storeText: string = readFileSync(join(srcRoot, "store/useStrategyStore.ts"), "utf8");
    expect(text).toContain("useStrategyStore");
    expect(text).toContain("buildStrategyByLegMap(");
    expect(text).not.toContain("api.listStrategies()");
    expect(storeText).toContain("api.listStrategyPairs()");
    expect(storeText).not.toContain("api.listStrategies()");
  });

  it("static_strategy_page_lazy_chunks_gate: StrategyPage lazy-loads heavy subviews", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const text: string = readFileSync(join(srcRoot, "pages/StrategyPage.tsx"), "utf8");
    for (const sym of [
      "PairSignalPanel",
      "SpreadStrategyEditor",
      "RotationStrategyEditor",
      "NewPairModal",
    ]) {
      expect(text, `${sym} must be lazy-loaded in StrategyPage.tsx`).toMatch(
        new RegExp(`const\\s+${sym}\\s*=\\s*lazy\\(`),
      );
    }
  });

  it("static_strategy_list_id_confirm_and_ds_tokens_gate: StrategyList resolves confirm targets by ID and no production file uses undefined legacy tokens", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const text: string = readFileSync(join(srcRoot, "components/strategy/StrategyList.tsx"), "utf8");
    expect(text).toContain("type PendingAction");
    expect(text).toContain("pendingAction.pairId");
    expect(text).toContain("pendingAction.subId");
    expect(text).toContain("resolvedPairs.find((p) => p.id === pendingAction.pairId)");

    const walk = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        if (entry.name === "__tests__") continue;
        const full = join(dir, entry.name);
        if (entry.isDirectory()) {
          walk(full, out);
        } else if (entry.name.endsWith(".ts") || entry.name.endsWith(".tsx")) {
          out.push(full);
        }
      }
      return out;
    };

    const hits: string[] = [];
    for (const file of walk(srcRoot)) {
      const content = readFileSync(file, "utf8");
      if (content.includes("var(--amber") || content.includes("var(--r-md)")) {
        hits.push(file);
      }
    }
    expect(hits, `legacy CSS tokens (--amber / --r-md) forbidden in production src: ${hits.join(", ")}`).toEqual([]);
  });

  it("static_pair_signal_panel_table_fixed_gate: PairSignalPanel uses table-fixed and max-w-0 truncation for 1280px layout safety", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const text: string = readFileSync(join(srcRoot, "components/strategy/PairSignalPanel.tsx"), "utf8");
    expect(text).toContain("table-fixed");
    expect(text).toContain("max-w-0");
  });

  it("static_ts_rs_generated_parity_gate: every generated ts-rs DTO is imported by src/lib/types.ts with zero unlinked hand-duplicates", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const generatedDir: string = join(srcRoot, "lib/generated");
    const typesSrc: string = readFileSync(join(srcRoot, "lib/types.ts"), "utf8");
    const generatedNames = readdirSync(generatedDir, { withFileTypes: true })
      .filter((e: { isFile: () => boolean; name: string }) => e.isFile() && e.name.endsWith(".ts"))
      .map((e: { name: string }) => e.name.replace(/\.ts$/, ""))
      .sort();

    expect(generatedNames.length).toBeGreaterThan(0);

    const missingImports: string[] = [];
    const handDuplicates: string[] = [];
    for (const name of generatedNames) {
      const importRe = new RegExp(
        `import\\s+type\\s*\\{[^}]*\\b${name}\\b[^}]*\\}\\s*from\\s*["']\\./generated/${name}["']`,
      );
      if (!importRe.test(typesSrc)) {
        missingImports.push(name);
      }
      // Hand-duplicated definitions use `export type <Name> = { ... }` directly instead of
      // re-exporting or wrapping `Generated<Name>` via `Omit<Generated<Name>, ...>`.
      const dupRe = new RegExp(`^export\\s+type\\s+${name}\\s*=\\s*\\{`, "m");
      if (dupRe.test(typesSrc)) {
        handDuplicates.push(name);
      }
    }

    expect(
      missingImports,
      `generated ts-rs types missing import in src/lib/types.ts: ${missingImports.join(", ")}`,
    ).toEqual([]);
    expect(
      handDuplicates,
      `hand-duplicated export type definitions for ts-rs DTOs in src/lib/types.ts: ${handDuplicates.join(", ")}`,
    ).toEqual([]);
  });

  it("static_global_sticky_table_headers_gate: DataTable, SignalTableShell + callers, and ManualProtectionTable use opaque sticky headers with border-separate", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const read = (rel: string): string => readFileSync(join(srcRoot, rel), "utf8");

    const dataTable = read("components/ui/DataTable.tsx");
    expect(dataTable).toContain("stickyHeader = true");
    expect(dataTable).toContain("disableVirtualization = false");
    expect(dataTable).toContain("border-separate border-spacing-0");
    expect(dataTable).toContain("sticky top-0 z-10");
    expect(dataTable).toContain("bg-ds-panel-2");
    expect(dataTable).not.toContain("bg-ds-panel-2/60");

    const dataPage = read("pages/DataPage.tsx");
    expect(dataPage).toContain("disableVirtualization={expandedKey !== null}");

    const signalPrimitives = read("components/strategy/shared/SignalTablePrimitives.tsx");
    expect(signalPrimitives).toContain("border-separate border-spacing-0");
    expect(signalPrimitives).toContain("sticky top-0 z-10");
    expect(signalPrimitives).toContain("bg-ds-panel-2");
    expect(signalPrimitives).not.toContain("bg-ds-bg-2/55");

    for (const rel of [
      "components/strategy/AnalyzePanel.tsx",
      "components/strategy/PairSignalPanel.tsx",
      "components/strategy/rotation/RotationSignalView.tsx",
    ]) {
      const src = read(rel);
      expect(src, `${rel} must not use border-collapse`).not.toContain("border-collapse");
      expect(src, `${rel} must not use semi-transparent bg-ds-bg-2/55 header bg`).not.toContain("bg-ds-bg-2/55");
      expect(src, `${rel} must use border-separate border-spacing-0`).toContain("border-separate border-spacing-0");
    }

    const positionsSrc = read("components/trading/PositionsSection.tsx");
    const mptStart = positionsSrc.indexOf("function ManualProtectionTable");
    const mptEnd = positionsSrc.indexOf("function RotationGroupCard", mptStart);
    expect(mptStart).toBeGreaterThan(-1);
    expect(mptEnd).toBeGreaterThan(mptStart);
    const mptBody = positionsSrc.slice(mptStart, mptEnd);
    expect(mptBody).toContain("max-h-[360px] overflow-auto");
    expect(mptBody).toContain("border-separate border-spacing-0");
    expect(mptBody).toContain("sticky top-0 z-10");
    expect(mptBody).toContain("bg-ds-panel-2");
    expect(mptBody).not.toContain("border-collapse");

    const walkTsx = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walkTsx(full, out);
        else if (entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    let tableFiles = 0;
    for (const file of walkTsx(srcRoot)) {
      const rel = relative(srcRoot, file).replace(/\\/g, "/");
      if (rel.includes("__tests__/") || rel.endsWith("Skeleton.tsx")) continue;
      const src: string = readFileSync(file, "utf8");
      expect(src, `${rel} must not pass stickyHeader={false}`).not.toMatch(/stickyHeader=\{\s*false\s*\}/);
      if (/<table\b/.test(src)) {
        tableFiles += 1;
        expect(src, `${rel} contains <table> and must use border-separate`).toContain("border-separate");
        expect(src, `${rel} contains <table> and must use sticky top-0 headers`).toContain("sticky top-0");
      }
    }
    expect(tableFiles).toBeGreaterThanOrEqual(3);
  });

  it("static_pos_grid_locked_tracks_gate: .pos-grid keeps exact locked 140px pnl and 88px action tracks", () => {
    const cssPath = fileURLToPath(new URL("../index.css", import.meta.url));
    const css = readFileSync(cssPath, "utf8");
    expect(css).toContain("grid-template-columns: 144px 82px 104px minmax(348px, 1fr) 140px 88px;");
  });

  it("static_dispatch_status_no_duplication_gate: backend dispatch_status never duplicates strategy or symbol from Card 2", () => {
    const strategyCmdPath = fileURLToPath(new URL("../../src-tauri/src/commands/strategy.rs", import.meta.url));
    const rustSrc = readFileSync(strategyCmdPath, "utf8");
    expect(rustSrc).not.toContain("锁仓运行 · {owner}");
    expect(rustSrc).not.toContain("仅护仓 · {owner}");
  });

  it("static_analyze_panel_negative_mintrip_sign_gate: AnalyzePanel branches label on minTrip < 0 instead of showing 保底净赚 for losses", () => {
    const analyzePath = fileURLToPath(new URL("../components/strategy/AnalyzePanel.tsx", import.meta.url));
    const src = readFileSync(analyzePath, "utf8");
    expect(src).toContain("单趟预估净亏");
    expect(src).toContain("minTrip < 0");
  });

  it("static_account_summary_no_useshallow_loop_gate: AccountSummaryStrip never wraps summarizeAccounts in useShallow", () => {
    const accPath = fileURLToPath(new URL("../pages/AccountPage.tsx", import.meta.url));
    const src = readFileSync(accPath, "utf8");
    expect(src).not.toMatch(/useShallow\s*\(\s*\([^)]*\)\s*=>\s*summarizeAccounts/);
    expect(src).toMatch(/useMemo\s*\(\s*\(\)\s*=>\s*summarizeAccounts\(accounts,\s*live\)/);
  });

  it("static_select_dropdown_search_skips_disabled_gate: SelectDropdown search resets highlight to first enabled option", () => {
    const ddPath = fileURLToPath(new URL("../components/ui/SelectDropdown.tsx", import.meta.url));
    const src = readFileSync(ddPath, "utf8");
    expect(src).not.toMatch(/setQuery\(e\.target\.value\);\s*setHighlight\(0\)/);
    expect(src).toMatch(/nextVisible\.findIndex\(\(o\)\s*=>\s*!o\.disabled\)/);
  });

  it("static_strategy_silent_refresh_isolation_gate: 15s silent refresh never increments manual analyzeReqIdRef", () => {
    const spPath = fileURLToPath(new URL("../pages/StrategyPage.tsx", import.meta.url));
    const src = readFileSync(spPath, "utf8");
    const intervalStart = src.indexOf("const t = setInterval(() => {");
    expect(intervalStart).toBeGreaterThan(-1);
    const intervalEnd = src.indexOf("}, 15_000);", intervalStart);
    expect(intervalEnd).toBeGreaterThan(intervalStart);
    const intervalBlock = src.slice(intervalStart, intervalEnd);
    expect(intervalBlock).toContain("manualAnalyzeInFlightRef.current > 0");
    expect(intervalBlock).not.toContain("++analyzeReqIdRef.current");
  });

  it("static_statcard_width_and_hashchange_guard_gate: StatCard keeps w-full inside Tooltip and hashchange respects dirty guard", () => {
    const statPath = fileURLToPath(new URL("../components/ui/StatCard.tsx", import.meta.url));
    const statSrc = readFileSync(statPath, "utf8");
    expect(statSrc).toContain("w-full bg-ds-panel");
    const appPath = fileURLToPath(new URL("../App.tsx", import.meta.url));
    const appSrc = readFileSync(appPath, "utf8");
    expect(appSrc).toMatch(/onHashChange[\s\S]*?requestPageChange\(/);
  });

  it("static_default_window_1280_layout_gate: no xl:/2xl: breakpoints and action banners keep right-aligned non-wrapping buttons at 1280x800", () => {
    const srcRoot: string = fileURLToPath(new URL("../", import.meta.url));
    const walkTsx = (dir: string, out: string[] = []): string[] => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        if (entry.name === "__tests__") continue;
        const full: string = join(dir, entry.name);
        if (entry.isDirectory()) walkTsx(full, out);
        else if (entry.name.endsWith(".tsx")) out.push(full);
      }
      return out;
    };
    const xlHits: string[] = [];
    for (const file of walkTsx(srcRoot)) {
      const text: string = readFileSync(file, "utf8");
      if (/\b(?:xl|2xl):/.test(text)) {
        xlHits.push(relative(srcRoot, file).replace(/\\/g, "/"));
      }
    }
    expect(xlHits, `xl:/2xl: breakpoints break default 1280x800 window layout: ${xlHits.join(", ")}`).toEqual([]);

    const rotSrc: string = readFileSync(join(srcRoot, "components/strategy/rotation/RotationSignalView.tsx"), "utf8");
    expect(rotSrc).toContain("grid-cols-1 lg:grid-cols-3");

    const pairSrc: string = readFileSync(join(srcRoot, "components/strategy/PairSignalPanel.tsx"), "utf8");
    expect(pairSrc).toContain('<VerdictBanner tone={verdict.tone} className="flex items-center justify-between gap-3">');
    expect(pairSrc).toContain('<span className="min-w-0 flex-1 leading-relaxed">{verdict.text}</span>');

    const strategySrc: string = readFileSync(join(srcRoot, "pages/StrategyPage.tsx"), "utf8");
    expect(strategySrc).not.toMatch(/flex-wrap[^"]*border-ds-warn/);
    expect(strategySrc).toContain('<span className="min-w-0 flex-1 leading-relaxed">');

    const buttonSrc: string = readFileSync(join(srcRoot, "components/ui/Button.tsx"), "utf8");
    expect(buttonSrc).toContain("shrink-0 whitespace-nowrap");

    const analyzeSrc: string = readFileSync(join(srcRoot, "components/strategy/AnalyzePanel.tsx"), "utf8");
    expect(analyzeSrc).toContain("min-w-[960px] table-fixed");

    const consoleStoreSrc: string = readFileSync(join(srcRoot, "store/useConsoleStore.ts"), "utf8");
    expect(consoleStoreSrc).toContain("export function effectiveMaxConsoleHeight");

    const toastSrc: string = readFileSync(join(srcRoot, "components/Toast.tsx"), "utf8");
    expect(toastSrc).toContain("max-h-[calc(100vh-72px)]");
  });
});
