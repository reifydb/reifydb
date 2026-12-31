// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useState, useCallback, useEffect } from "react";

export interface CopyButtonProps {
  text: string;
  className?: string;
  label?: string;
  what?: string;
  onCopy?: () => void;
}

export function CopyButton({ text, className = "", label, what, onCopy }: CopyButtonProps) {
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    if (!copied) return;
    const reset = setTimeout(() => setCopied(false), 2000);
    return () => clearTimeout(reset);
  }, [copied]);

  const handleCopy = useCallback(async () => {
    await navigator.clipboard.writeText(text);
    setCopied(true);
    onCopy?.();
  }, [text, onCopy]);

  const name = `${copied ? "Copied" : "Copy"}${what ? ` ${what}` : ""}`;

  return (
    <button
      aria-label={label ? undefined : name}
      onClick={handleCopy}
      className={`inline-flex min-h-11 min-w-11 items-center justify-center gap-1.5 px-2 py-1 text-xs text-text-muted pointer-fine:min-h-0 pointer-fine:min-w-0
        rounded-sm border border-border-default hover:bg-bg-tertiary hover:text-text-primary ${className}`}
    >
      {copied ? (
        <>
          <svg width="14" height="14" viewBox="0 0 16 16" fill="none">
            <path d="M3 8.5l3 3 7-7" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
          {label ? "Copied!" : null}
        </>
      ) : (
        <>
          <svg width="14" height="14" viewBox="0 0 16 16" fill="none">
            <rect x="5" y="5" width="8" height="8" rx="1.5" stroke="currentColor" strokeWidth="1.5" />
            <path d="M3 11V3.5A.5.5 0 013.5 3H11" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
          </svg>
          {label ?? null}
        </>
      )}
    </button>
  );
}
