// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export type StatusTone = "success" | "warning" | "danger" | "idle";

export interface StatusDotProps {
  tone: StatusTone;
  size?: "sm" | "md";
  label?: string;
  pulse?: boolean;
  className?: string;
}

const tones: Record<StatusTone, string> = {
  success: "bg-status-success",
  warning: "bg-status-warning",
  danger: "bg-status-error",
  idle: "bg-text-muted",
};

export function StatusDot({ tone, size = "md", label, pulse = false, className = "" }: StatusDotProps): ReactNode {
  const words = label ? { role: "img", "aria-label": label, title: label } : { "aria-hidden": true };
  return <span {...words} className={`inline-block shrink-0 rounded-full ${size === "sm" ? "h-1.5 w-1.5" : "h-2.5 w-2.5"} ${tones[tone]} ${pulse ? "animate-pulse" : ""} ${className}`} />;
}
