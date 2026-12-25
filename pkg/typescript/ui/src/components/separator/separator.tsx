// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export interface SeparatorProps {
  className?: string;
}

export function Separator({ className = "" }: SeparatorProps) {
  return <div className={`h-px w-full shrink-0 bg-border-default ${className}`} />;
}
