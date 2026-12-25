// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

type BadgeVariant = "active" | "inactive" | "coming-soon" | "default" | "signal" | "success" | "danger" | "warning" | "error" | "outline";

const variantStyles: Record<BadgeVariant, string> = {
  active: "border-border-default text-text-primary",
  inactive: "border-border-default text-text-secondary",
  "coming-soon": "border-border-default text-text-secondary",
  default: "border-border-default text-text-primary",
  signal: "border-border-default text-text-primary",
  success: "border-status-success/40 text-status-success",
  danger: "border-status-error/40 text-status-error",
  warning: "border-status-warning/40 text-status-warning",
  error: "border-status-error/40 text-status-error",
  outline: "border-border-default text-text-muted",
};

const box = "rounded-sm border px-1.5 font-mono text-[11px] font-medium leading-4 whitespace-nowrap";

export interface BadgeProps {
  variant?: BadgeVariant;
  children: ReactNode;
  className?: string;
  onClick?: () => void;
}

export function Badge({ variant = "default", children, className = "", onClick }: BadgeProps) {
  return (
    <span
      className={`inline-flex items-center ${box} ${variantStyles[variant]} ${className}`}
      onClick={onClick}
    >
      {children}
    </span>
  );
}
