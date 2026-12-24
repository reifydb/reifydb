// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ButtonHTMLAttributes, ReactNode } from "react";
import { DefaultLockIcon } from "../../internal/default-lock-icon.js";

export type DisabledTabVariant = "coming-soon" | "locked" | "disabled";
export type DisabledTabSize = "sm" | "md";

const variantStyles: Record<DisabledTabVariant, string> = {
  "coming-soon": "opacity-50",
  locked: "opacity-60",
  disabled: "opacity-40",
};

const sizeStyles: Record<DisabledTabSize, string> = {
  sm: "px-3 py-1 rounded-md bg-bg-tertiary text-xs",
  md: "px-4 py-2.5 rounded-sm border border-dotted border-border-default text-sm",
};

export interface DisabledTabProps extends Omit<ButtonHTMLAttributes<HTMLButtonElement>, "disabled"> {
  variant?: DisabledTabVariant;
  size?: DisabledTabSize;
  children: ReactNode;
  className?: string;
}

export function DisabledTab({
  variant = "coming-soon",
  size = "md",
  children,
  className = "",
  ...props
}: DisabledTabProps) {
  return (
    <button
      {...props}
      disabled
      data-variant={variant}
      data-size={size}
      className={`inline-flex items-center gap-2 shrink-0 font-mono cursor-not-allowed text-text-muted ${sizeStyles[size]} ${variantStyles[variant]} ${className}`}
    >
      {children}
    </button>
  );
}

export interface DisabledTabIconProps {
  children?: ReactNode;
  className?: string;
}

export function DisabledTabIcon({ children, className = "" }: DisabledTabIconProps) {
  return (
    <span
      className={`inline-flex h-3 w-3 shrink-0 items-center justify-center [&>svg]:h-full [&>svg]:w-full ${className}`}
    >
      {children ?? <DefaultLockIcon />}
    </span>
  );
}

export interface DisabledTabLabelProps {
  children: ReactNode;
  className?: string;
}

export function DisabledTabLabel({ children, className = "" }: DisabledTabLabelProps) {
  return <span className={className}>{children}</span>;
}
