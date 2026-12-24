// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export interface BrandProps {
  name: string;
  className?: string;
}

export function Brand({ name, className = "" }: BrandProps) {
  return (
    <span className={`inline-flex items-center gap-2.5 font-mono font-bold text-text-primary ${className}`}>
      <span aria-hidden="true" className="brand-bird h-8 w-8 shrink-0" />
      {name}
    </span>
  );
}
