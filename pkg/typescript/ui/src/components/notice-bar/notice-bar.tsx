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
    <div role="status" className={`flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-border-default bg-bg-tertiary px-4 py-2 text-sm text-text-primary ${className}`}>
      <p className="min-w-0 flex-1 max-sm:basis-full">
        <b className="font-semibold">{title}</b>
        {children && <span className="text-text-secondary"> {children}</span>}
      </p>
      {action}
    </div>
  );
}
