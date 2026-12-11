import React from "react";
import { Badge, Button } from "../ui";

export type StrategyCatalogItem = {
  kind: string;
  name: string;
  subtitle: string;
  description: string;
  tags: string[];
};

/** Registered strategy templates shown in the strategy picker. */
export const STRATEGY_CATALOG: StrategyCatalogItem[] = [
  {
    kind: "spread",
    name: "价差均值回归",
    subtitle: "Spread Mean Reversion",
    description:
      "跨交易所双腿监控实时盘口价差，偏离中轴并持续达到阈值时同步开仓，回归时平仓套利；支持手动指定标的与自动池轮动。",
    tags: ["手动模式", "自动池", "单账户独占"],
  },
];

type StrategyPickerProps = {
  onSelect: (kind: string) => void;
  onBack: () => void;
};

export default function StrategyPicker({ onSelect, onBack }: StrategyPickerProps) {
  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-3">
        <div>
          <h2 className="text-base font-semibold text-ds-text-1">选择策略类型</h2>
          <p className="text-xs text-ds-text-3 mt-0.5">
            选择要创建的策略模板，随后配置双腿账户、标的与风控参数。
          </p>
        </div>
        <Button variant="secondary" size="sm" onClick={onBack}>
          返回列表
        </Button>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
        {STRATEGY_CATALOG.map((item) => (
          <button
            key={item.kind}
            type="button"
            onClick={() => onSelect(item.kind)}
            className="group text-left rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card p-5 transition-[transform,background-color,border-color] duration-ds-fast ease-ds-out hover:border-ds-accent/70 hover:bg-ds-panel-2 active:scale-[0.99] ds-focus-ring flex flex-col justify-between gap-4"
          >
            <div className="space-y-2.5">
              <div className="flex items-start justify-between gap-2">
                <div>
                  <div className="text-[15px] font-semibold text-ds-text-1 group-hover:text-ds-accent transition-colors">
                    {item.name}
                  </div>
                  <div className="text-xs font-mono text-ds-text-3 mt-0.5">{item.subtitle}</div>
                </div>
                <Badge tone="neutral" variant="tag">
                  {item.kind}
                </Badge>
              </div>

              <p className="text-xs leading-relaxed text-ds-text-2">{item.description}</p>
            </div>

            <div className="flex items-center justify-between gap-2 pt-3 border-t border-ds-line/80">
              <div className="flex flex-wrap items-center gap-1.5">
                {item.tags.map((tag) => (
                  <Badge key={tag} tone="neutral" variant="tag">
                    {tag}
                  </Badge>
                ))}
              </div>
              <span className="text-xs font-medium text-ds-accent shrink-0 group-hover:translate-x-0.5 transition-transform">
                进入配置 →
              </span>
            </div>
          </button>
        ))}
      </div>
    </div>
  );
}
