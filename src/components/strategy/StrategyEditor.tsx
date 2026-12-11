import React from "react";
import type { StrategyEditorProps } from "./shared/EditorPrimitives";
import SpreadStrategyEditor from "./spread/SpreadStrategyEditor";

export default function StrategyEditor(props: StrategyEditorProps) {
  return <SpreadStrategyEditor {...props} />;
}
