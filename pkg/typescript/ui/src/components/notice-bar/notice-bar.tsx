// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export interface NoticeBarProps {
  title: string;
  action?: ReactNode;
  children?: ReactNode;
  className?: string;
}

export function NoticeBar({ title, action, children, className = "" }: NoticeBarProps): ReactNode {
  return (
    <div role="status" className={`flex items-center gap-4 border-b border-border-default bg-bg-tertiary px-[var(--bar-pad,1rem)] py-2 text-sm text-text-primary ${className}`}>
      <p className="min-w-0 flex-1">
        <b className="font-semibold">{title}</b>
        {children && <span className="text-text-secondary max-sm:hidden"> {children}</span>}
      </p>
      {action && <div className="max-w-[65%] shrink-0">{action}</div>}
    </div>
  );
}
