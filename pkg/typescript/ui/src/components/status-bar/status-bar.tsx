// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

type StatusDot = "success" | "warning" | "danger" | "idle";

export interface StatusBarItem {
  dot?: StatusDot;
  label: ReactNode;
}

export interface StatusBarProps {
  items: StatusBarItem[];
  trailing?: ReactNode;
  className?: string;
}

const dotColors: Record<StatusDot, string> = {
  success: "bg-status-success",
  warning: "bg-status-warning",
  danger: "bg-status-error",
  idle: "bg-text-muted",
};

export function StatusBar({ items, trailing, className = "" }: StatusBarProps) {
  return (
    <div className={`flex min-h-9 shrink-0 flex-wrap items-center gap-2 border-t border-border-default bg-bg-secondary px-4 py-1.5 ${className}`}>
      {items.map((item, i) => (
        <div key={i} className="flex items-center gap-1.5 border border-dashed border-border-default px-2 py-px font-mono text-[11px] text-text-secondary">
          {item.dot && (
            <span className={`inline-block h-1.5 w-1.5 ${dotColors[item.dot]}`} />
          )}
          {item.label}
        </div>
      ))}
      {trailing && <div className="ml-auto text-xs text-text-muted">{trailing}</div>}
    </div>
  );
}
