// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export interface ChipProps {
  active: boolean;
  disabled?: boolean;
  onClick: () => void;
  children: ReactNode;
  className?: string;
}

export function Chip({ active, disabled, onClick, children, className = "" }: ChipProps) {
  return (
    <button
      type="button"
      aria-pressed={active}
      disabled={disabled}
      onClick={onClick}
      className={`inline-flex min-h-11 min-w-11 items-center justify-center gap-2 font-mono text-xs font-semibold px-3 py-1 rounded-sm border cursor-pointer whitespace-nowrap focus-visible:outline-2 focus-visible:outline-action disabled:pointer-events-none disabled:opacity-50 pointer-fine:min-h-7 pointer-fine:min-w-0 ${
        active
          ? "text-text-primary border-action bg-action/10"
          : "text-text-secondary bg-bg-tertiary border-border-default hover:text-text-primary hover:border-action"
      } ${className}`}
    >
      {children}
    </button>
  );
}
