// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export interface BrandProps {
  name: string;
  className?: string;
}

export function Brand({ name, className = "" }: BrandProps) {
  return (
    <span className={`inline-flex items-center gap-2.5 font-mono font-bold text-text-primary ${className}`}>
      <svg viewBox="0 0 64 64" aria-hidden="true" className="data-panel h-8 w-8 shrink-0">
        <rect x=".5" y=".5" width="63" height="63" rx="13.5" className="fill-bg-primary stroke-border-default" />
        <path
          className="fill-text-primary"
          d="M13 54C10 31 19 12 37 12c11 0 18 7 18.500 17.500.3 6.500-2 11.500-5.500 15.500.6-6.500-2-9.500-6.500-9.500-5.500 0-7.500 4.500-6 10.500L40 54Z"
        />
        <path className="fill-bg-primary" d="M27 21.500 47 24.500 44 29.500C37 30 31 27 27 21.500Z" />
        <circle cx="40.500" cy="26.200" r="2.900" className="fill-mark" />
      </svg>
      {name}
    </span>
  );
}
