// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import { StatusDot, type StatusTone } from "../status-dot/index.js";

export interface StatusBarItem {
  dot?: StatusTone;
  label: ReactNode;
}

export interface StatusBarProps {
  items: StatusBarItem[];
  trailing?: ReactNode;
  className?: string;
}

export function StatusBar({ items, trailing, className = "" }: StatusBarProps) {
  return (
    <div className={`flex min-h-9 shrink-0 flex-wrap items-center gap-2 border-t border-border-default bg-bg-secondary px-4 py-1.5 ${className}`}>
      {items.map((item, i) => (
        <div key={i} className="flex items-center gap-1.5 border border-dashed border-border-default px-2 py-px font-mono text-[11px] text-text-secondary">
          {item.dot && <StatusDot tone={item.dot} size="sm" />}
          {item.label}
        </div>
      ))}
      {trailing && <div className="ml-auto text-xs text-text-muted">{trailing}</div>}
    </div>
  );
}
