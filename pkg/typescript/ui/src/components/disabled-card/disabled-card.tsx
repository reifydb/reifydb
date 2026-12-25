// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import { DefaultLockIcon } from "../../internal/default-lock-icon.js";

export type DisabledCardVariant = "coming-soon" | "locked" | "disabled";

const variantStyles: Record<DisabledCardVariant, string> = {
  "coming-soon": "opacity-50",
  locked: "opacity-60",
  disabled: "opacity-40",
};

export interface DisabledCardProps {
  variant?: DisabledCardVariant;
  pad?: "none" | "sm";
  children: ReactNode;
  className?: string;
}

const pads = { none: "", sm: "p-4" };

export function DisabledCard({ variant = "coming-soon", pad = "sm", children, className = "" }: DisabledCardProps) {
  return (
    <div
      data-variant={variant}
      className={`card-modern border-dotted ${pads[pad]} cursor-default ${variantStyles[variant]} ${className}`}
    >
      {children}
    </div>
  );
}

export interface DisabledCardHeaderProps {
  children: ReactNode;
  className?: string;
}

export function DisabledCardHeader({ children, className = "" }: DisabledCardHeaderProps) {
  return <div className={`flex items-center gap-1.5 ${className}`}>{children}</div>;
}

export interface DisabledCardIconProps {
  children?: ReactNode;
  className?: string;
}

export function DisabledCardIcon({ children, className = "" }: DisabledCardIconProps) {
  return (
    <span
      className={`inline-flex h-3 w-3 shrink-0 items-center justify-center text-text-muted [&>svg]:h-full [&>svg]:w-full ${className}`}
    >
      {children ?? <DefaultLockIcon />}
    </span>
  );
}

export interface DisabledCardTitleProps {
  children: ReactNode;
  className?: string;
}

export function DisabledCardTitle({ children, className = "" }: DisabledCardTitleProps) {
  return <span className={`text-sm font-medium text-text-muted ${className}`}>{children}</span>;
}

export interface DisabledCardDescriptionProps {
  children: ReactNode;
  className?: string;
}

export function DisabledCardDescription({ children, className = "" }: DisabledCardDescriptionProps) {
  return <div className={`mt-1 line-clamp-2 text-xs text-text-muted ${className}`}>{children}</div>;
}

export interface DisabledCardBadgeProps {
  children: ReactNode;
  className?: string;
}

export function DisabledCardBadge({ children, className = "" }: DisabledCardBadgeProps) {
  return (
    <div className={`mt-3 ${className}`}>
      <span className="inline-flex items-center rounded-full bg-bg-tertiary px-2 py-0.5 font-mono text-[10px] font-semibold text-text-secondary">
        {children}
      </span>
    </div>
  );
}
