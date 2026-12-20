import { DEFAULT_ROTATION_PARAMS } from "../../../lib/types";
import type {
  RotationFormValues,
  RotationNumericParamKey,
  RotationParams,
  SaveRotationStrategyInput,
} from "../../../lib/types";

export const ROTATION_NUMERIC_KEYS: RotationNumericParamKey[] = [
  "marginPerLegUsd",
  "autoPoolSize",
  "basisWindowHours",
  "minAprPct",
  "cooldownSeconds",
  "minCorridorPct",
  "protectLiqBufferPct",
  "entryEdgeBps",
  "exitEdgeBps",
  "timingTimeoutMin",
  "makerTimeoutSec",
  "orderSlippageBps",
  "tpBufferBps",
  "takeProfitMinUsd",
];

function parseOrDefault(raw: string, fallback: number): number {
  const trimmed = raw.trim();
  if (trimmed === "") return fallback;
  return Number(trimmed);
}

export function validateRotationForm(
  form: RotationFormValues,
):
  | { ok: true; input: SaveRotationStrategyInput }
  | { ok: false; errors: Record<string, string> } {
  const errors: Record<string, string> = {};

  if (!form.legA.exchangeId) errors.legA = "请选择 A 腿交易所";
  if (!form.legA.accountId) errors.accA = "请选择 A 腿账户";
  if (!form.legB.exchangeId) errors.legB = "请选择 B 腿交易所";
  if (!form.legB.accountId) errors.accB = "请选择 B 腿账户";
  if (form.legA.accountId && form.legA.accountId === form.legB.accountId) {
    errors.accB = "A / B 两腿不能使用同一账户";
  }

  const parsed: RotationParams = {
    ...DEFAULT_ROTATION_PARAMS,
    makerLegMode: form.makerLegMode,
    protectOrders: form.protectOrders,
  };

  for (const key of ROTATION_NUMERIC_KEYS) {
    const val = parseOrDefault(form.params[key] ?? "", DEFAULT_ROTATION_PARAMS[key]);
    if (!Number.isFinite(val)) {
      errors[key] = "请输入有效数字";
    } else {
      parsed[key] = val;
    }
  }

  if (!errors.marginPerLegUsd && parsed.marginPerLegUsd <= 0) {
    errors.marginPerLegUsd = "必须大于 0";
  }
  if (
    !errors.autoPoolSize &&
    (!Number.isInteger(parsed.autoPoolSize) ||
      parsed.autoPoolSize < 1 ||
      parsed.autoPoolSize > 2000)
  ) {
    errors.autoPoolSize = "需为 1 ~ 2000 之间的整数";
  }
  if (
    !errors.basisWindowHours &&
    (parsed.basisWindowHours < 0.5 || parsed.basisWindowHours > 48)
  ) {
    errors.basisWindowHours = "需在 0.5 ~ 48 小时之间";
  }
  if (
    !errors.minAprPct &&
    (parsed.minAprPct < -1000 || parsed.minAprPct > 100_000)
  ) {
    errors.minAprPct = "需在 -1000% ~ 100000% 之间";
  }
  if (!errors.cooldownSeconds && parsed.cooldownSeconds < 0) {
    errors.cooldownSeconds = "不能为负数";
  }
  if (
    !errors.minCorridorPct &&
    (parsed.minCorridorPct < 0.5 || parsed.minCorridorPct > 80)
  ) {
    errors.minCorridorPct = "需在 0.5% ~ 80% 之间";
  }
  if (
    !errors.protectLiqBufferPct &&
    (parsed.protectLiqBufferPct < 0.2 || parsed.protectLiqBufferPct > 25)
  ) {
    errors.protectLiqBufferPct = "需在 0.2% ~ 25% 之间";
  }
  if (!errors.entryEdgeBps && parsed.entryEdgeBps < 0) {
    errors.entryEdgeBps = "不能为负数";
  }
  if (!errors.exitEdgeBps && parsed.exitEdgeBps < 0) {
    errors.exitEdgeBps = "不能为负数";
  }
  if (!errors.timingTimeoutMin && parsed.timingTimeoutMin < 0) {
    errors.timingTimeoutMin = "不能为负数";
  }
  if (
    !errors.makerTimeoutSec &&
    !(
      parsed.makerTimeoutSec === 0 ||
      (parsed.makerTimeoutSec >= 1 && parsed.makerTimeoutSec <= 600)
    )
  ) {
    errors.makerTimeoutSec = "需为 0（关闭）或在 1 ~ 600 秒之间";
  }
  if (
    !errors.orderSlippageBps &&
    (parsed.orderSlippageBps < 0 || parsed.orderSlippageBps > 300)
  ) {
    errors.orderSlippageBps = "需在 0 ~ 300 bps 之间";
  }
  if (!errors.tpBufferBps && parsed.tpBufferBps < 0) {
    errors.tpBufferBps = "不能为负数";
  }
  if (!errors.takeProfitMinUsd && parsed.takeProfitMinUsd < 0) {
    errors.takeProfitMinUsd = "不能为负数";
  }

  if (Object.keys(errors).length > 0) {
    return { ok: false, errors };
  }

  return {
    ok: true,
    input: {
      id: form.id,
      legA: { ...form.legA, symbol: "" },
      legB: { ...form.legB, symbol: "" },
      params: parsed,
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    },
  };
}
