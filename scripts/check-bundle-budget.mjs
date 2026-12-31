import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";

const ASSETS_DIR = path.resolve(process.cwd(), "dist", "assets");
const JS_GZIP_BUDGET_KB = 120;
const JS_TOTAL_GZIP_BUDGET_KB = 240;
const CSS_GZIP_BUDGET_KB = 12;
const CSS_TOTAL_GZIP_BUDGET_KB = 12;

function toKb(bytes) {
  return bytes / 1000;
}

function fmtKb(bytes) {
  return `${toKb(bytes).toFixed(2)} kB`;
}

if (!fs.existsSync(ASSETS_DIR)) {
  console.error(
    `[bundle-budget] Missing ${ASSETS_DIR}. Run "npm run build" first.`
  );
  process.exit(1);
}

const entries = fs.readdirSync(ASSETS_DIR).sort();
const jsFiles = entries.filter((f) => f.endsWith(".js"));
const cssFiles = entries.filter((f) => f.endsWith(".css"));

if (jsFiles.length === 0 || cssFiles.length === 0) {
  console.error(
    `[bundle-budget] Expected at least one .js and one .css asset in ${ASSETS_DIR} (found ${jsFiles.length} js, ${cssFiles.length} css).`
  );
  process.exit(1);
}

let failed = false;

function inspect(files, label, budgetKb, totalBudgetKb) {
  let maxGzipBytes = 0;
  let totalGzipBytes = 0;
  let maxFile = "";
  for (const file of files) {
    const fullPath = path.join(ASSETS_DIR, file);
    const raw = fs.readFileSync(fullPath);
    const gzip = zlib.gzipSync(raw);
    const gzKb = toKb(gzip.length);
    totalGzipBytes += gzip.length;
    console.log(
      `[bundle-budget] ${label} ${file}: raw=${fmtKb(raw.length)}  gzip=${fmtKb(gzip.length)} (budget <= ${budgetKb.toFixed(2)} kB)`
    );
    if (gzip.length > maxGzipBytes) {
      maxGzipBytes = gzip.length;
      maxFile = file;
    }
    if (gzKb > budgetKb) {
      console.error(
        `[bundle-budget] FAIL: ${file} gzip ${gzKb.toFixed(2)} kB exceeds ${label} budget of ${budgetKb.toFixed(2)} kB`
      );
      failed = true;
    }
  }
  const totalKb = toKb(totalGzipBytes);
  console.log(
    `[bundle-budget] ${label} TOTAL (${files.length} files): gzip=${fmtKb(totalGzipBytes)} (total budget <= ${totalBudgetKb.toFixed(2)} kB)`
  );
  if (totalKb > totalBudgetKb) {
    console.error(
      `[bundle-budget] FAIL: cumulative ${label} gzip ${totalKb.toFixed(2)} kB exceeds total budget of ${totalBudgetKb.toFixed(2)} kB`
    );
    failed = true;
  }
  return { maxFile, maxGzipBytes, totalGzipBytes };
}

inspect(jsFiles, "JS", JS_GZIP_BUDGET_KB, JS_TOTAL_GZIP_BUDGET_KB);
inspect(cssFiles, "CSS", CSS_GZIP_BUDGET_KB, CSS_TOTAL_GZIP_BUDGET_KB);

if (failed) {
  process.exit(1);
}

console.log("[bundle-budget] PASS: all JS/CSS bundles are within gzip budgets.");
