import React from "react";
import { Button } from "./ui";

type Props = { children: React.ReactNode };
type State = { error: Error | null };

/** Top-level error boundary so an unexpected render error never blanks the window. */
export default class ErrorBoundary extends React.Component<Props, State> {
  state: State = { error: null };

  static getDerivedStateFromError(error: Error): State {
    return { error };
  }

  componentDidCatch(error: Error, info: React.ErrorInfo) {
    console.error("UI ErrorBoundary caught:", error, info.componentStack);
  }

  render() {
    if (this.state.error) {
      return (
        <div className="flex h-screen items-center justify-center bg-ds-bg p-6">
          <div className="max-w-md rounded-ds-md border border-ds-line bg-ds-panel p-5 shadow-ds-card">
            <div className="text-base font-semibold text-ds-text-1">界面渲染异常</div>
            <div className="mt-2 break-words text-[13px] text-ds-down">
              {this.state.error.message || "未知错误"}
            </div>
            <div className="mt-4 flex gap-2">
              <Button variant="secondary" size="sm" onClick={() => this.setState({ error: null })}>
                重试
              </Button>
              <Button variant="secondary" size="sm" onClick={() => window.location.reload()}>
                刷新页面
              </Button>
            </div>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
