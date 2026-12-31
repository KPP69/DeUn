import { displaySymbol } from "../../../lib/symbol";
import { DEFAULT_PARAMS, PARAM_KEYS, toNativeSymbol } from "../../../lib/types";
import type {
  CommonSymbolRank,
  SaveStrategyInput,
  SpreadParams,
  StrategyFormValues,
  VenueSchema,
} from "../../../lib/types";

const parseNumbers = (
  values: Record<string, string>,
  keys: readonly string[],
  errors: Record<string, string>,
  optionalDefaults: Record<string, number>,
): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const k of keys) {
    const raw = (values[k] ?? "").trim();
    if (raw === "" && k in optionalDefaults) {
      out[k] = optionalDefaults[k];
      continue;
    }
    const n = Number(raw);
    if (raw === "" || !Number.isFinite(n)) {
      errors[k] = "必须是数字。";
      continue;
    }
    if (n < 0) {
      errors[k] = "不能为负数。";
      continue;
    }
    out[k] = n;
  }
  return out;
};

export type ValidationResult =
  | { ok: true; input: SaveStrategyInput }
  | { ok: false; errors: Record<string, string> };

export type ExistingLegsRef = {
  legA: { exchangeId: string; symbol: string };
  legB: { exchangeId: string; symbol: string };
};

/** Strategy 1 (`spread` — mean reversion) independent form parser & validator. */
export function validateSpreadForm(
  form: StrategyFormValues,
  ranked: CommonSymbolRank[] | null,
  venueSchemas: VenueSchema[] | null,
  existingInstance?: ExistingLegsRef | null,
): ValidationResult {
  const isAuto = form.mode === "auto";
  const errors: Record<string, string> = {};

  if (!form.legA.accountId) errors.legA = "请选择 A 腿账户。";
  if (!form.legB.accountId) errors.legB = "请选择 B 腿账户。";
  if (
    form.legA.accountId &&
    form.legB.accountId &&
    form.legA.accountId === form.legB.accountId
  ) {
    errors.legB = "A/B 腿不能选择同一个账户。";
  }
  const existingMatchesBase = (base: string): boolean =>
    existingInstance != null &&
    existingInstance.legA.exchangeId === form.legA.exchangeId &&
    existingInstance.legB.exchangeId === form.legB.exchangeId &&
    Boolean(existingInstance.legA.symbol) &&
    Boolean(existingInstance.legB.symbol) &&
    displaySymbol(existingInstance.legA.symbol) === base &&
    displaySymbol(existingInstance.legB.symbol) === base;

  if (!isAuto) {
    const sym = form.legA.symbol.trim();
    if (!sym) {
      errors.symbol = "请选择交易标的。";
    } else if (ranked === null) {
      if (!existingMatchesBase(sym)) {
        errors.symbol = "共同标的列表尚未加载完成，请稍候再保存。";
      }
    } else if (!ranked.some((r) => r.baseSymbol === sym) && !existingMatchesBase(sym)) {
      errors.symbol = "所选标的不在两所共同标的中。";
    }
  }

  const optionalDefaults: Record<string, number> = {
    midlineBps: DEFAULT_PARAMS.midlineBps,
    upperBps: DEFAULT_PARAMS.upperBps,
    lowerBps: DEFAULT_PARAMS.lowerBps,
    persistSec: DEFAULT_PARAMS.persistSec,
    takeFraction: DEFAULT_PARAMS.takeFraction,
    marginPerLegUsd: DEFAULT_PARAMS.marginPerLegUsd,
    leverageA: 0,
    leverageB: 0,
    orderSliceFrac: DEFAULT_PARAMS.orderSliceFrac ?? 0.5,
    maxConsecutiveFailures: DEFAULT_PARAMS.maxConsecutiveFailures ?? 3,
    feeBpsA: DEFAULT_PARAMS.feeBpsA,
    feeBpsB: DEFAULT_PARAMS.feeBpsB,
    inventoryScaleBps: DEFAULT_PARAMS.inventoryScaleBps ?? 5,
    inventoryFloorFrac: DEFAULT_PARAMS.inventoryFloorFrac ?? 0,
    legSlippageBps: DEFAULT_PARAMS.legSlippageBps ?? 0,
    hedgeSlippageBps: DEFAULT_PARAMS.hedgeSlippageBps ?? 20,
    cooldownSec: DEFAULT_PARAMS.cooldownSec ?? 10,
    maxPriceDiffBps: DEFAULT_PARAMS.maxPriceDiffBps ?? 500,
    autoPoolSize: DEFAULT_PARAMS.autoPoolSize ?? 200,
    autoMinUpperBps: DEFAULT_PARAMS.autoMinUpperBps ?? 0,
    autoMinLowerBps: DEFAULT_PARAMS.autoMinLowerBps ?? 0,
  };

  const activeKeys = isAuto ? PARAM_KEYS : PARAM_KEYS.filter((k) => k !== "autoPoolSize");
  const parsed = parseNumbers(form.params, activeKeys, errors, optionalDefaults) as Record<
    keyof SpreadParams,
    number
  >;
  if (!isAuto) {
    parsed.autoPoolSize = optionalDefaults.autoPoolSize;
  }
  // Strategy 1 (both manual & auto) calibrates midline and upper/lower bands
  // automatically from 24h history gated by `autoMinUpperBps`/`autoMinLowerBps`.
  parsed.midlineBps = 0;
  parsed.upperBps = 0;
  parsed.lowerBps = 0;
  if (isAuto) {
    parsed.leverageA = 0;
    parsed.leverageB = 0;
  }

  if (parsed.marginPerLegUsd !== undefined && parsed.marginPerLegUsd <= 0) {
    errors.marginPerLegUsd = "每腿保证金必须大于 0。";
  }
  if (!isAuto) {
    const bothAutoMax = parsed.leverageA === 0 && parsed.leverageB === 0;
    if (!bothAutoMax) {
      if (parsed.leverageA !== undefined && parsed.leverageA < 1) {
        errors.leverageA = "杠杆必须大于等于 1。";
      }
      if (parsed.leverageB !== undefined && parsed.leverageB < 1) {
        errors.leverageB = "杠杆必须大于等于 1。";
      }
    }
  }
  if (
    parsed.orderSliceFrac !== undefined &&
    (parsed.orderSliceFrac <= 0 || parsed.orderSliceFrac > 1)
  ) {
    errors.orderSliceFrac = "单笔比例必须大于 0 且不超过 1。";
  }
  if (
    isAuto &&
    parsed.autoPoolSize !== undefined &&
    (!Number.isInteger(parsed.autoPoolSize) || parsed.autoPoolSize > 200)
  ) {
    errors.autoPoolSize = "标的池上限必须为 0–200 的整数（0 表示上限 200）。";
  }
  if (
    parsed.maxConsecutiveFailures !== undefined &&
    (!Number.isInteger(parsed.maxConsecutiveFailures) ||
      parsed.maxConsecutiveFailures > 0xffff_ffff)
  ) {
    errors.maxConsecutiveFailures = "连续失败次数必须为 0 ~ 4294967295 的整数。";
  }
  if (
    parsed.takeFraction !== undefined &&
    (parsed.takeFraction <= 0 || parsed.takeFraction > 1)
  ) {
    errors.takeFraction = "吃深度比例必须大于 0 且不超过 1。";
  }
  if (
    parsed.inventoryFloorFrac !== undefined &&
    parsed.inventoryFloorFrac > 1
  ) {
    errors.inventoryFloorFrac = "偏移起点必须在 0 到 1 之间。";
  }
  if (parsed.maxPriceDiffBps !== undefined && parsed.maxPriceDiffBps > 10_000) {
    errors.maxPriceDiffBps = "最大价差保护不能超过 10000 bps。";
  }
  if (parsed.legSlippageBps !== undefined && parsed.legSlippageBps > 1_000) {
    errors.legSlippageBps = "滑点保护不能超过 1000 bps。";
  }
  if (parsed.hedgeSlippageBps !== undefined && parsed.hedgeSlippageBps > 1_000) {
    errors.hedgeSlippageBps = "补平滑点不能超过 1000 bps。";
  }
  if (parsed.cooldownSec !== undefined && parsed.cooldownSec > 3_600) {
    errors.cooldownSec = "冷却时间不能超过 3600 秒。";
  }

  if (Object.keys(errors).length > 0) {
    return { ok: false, errors };
  }

  const base = isAuto ? "" : form.legA.symbol.trim();
  const matched = ranked?.find((r) => r.baseSymbol === base);
  const preserveExisting = !isAuto && !matched && existingMatchesBase(base);
  const symA = isAuto
    ? ""
    : matched?.symbolA ??
      (preserveExisting
        ? existingInstance!.legA.symbol
        : toNativeSymbol(form.legA.exchangeId, base, venueSchemas));
  const symB = isAuto
    ? ""
    : matched?.symbolB ??
      (preserveExisting
        ? existingInstance!.legB.symbol
        : toNativeSymbol(form.legB.exchangeId, base, venueSchemas));

  return {
    ok: true,
    input: {
      id: form.id,
      pairId: form.pairId ?? null,
      kind: form.kind,
      mode: form.mode,
      legA: { ...form.legA, symbol: symA },
      legB: { ...form.legB, symbol: symB },
      params: { ...DEFAULT_PARAMS, ...parsed },
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    },
  };
}
