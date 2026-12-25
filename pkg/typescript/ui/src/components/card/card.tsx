// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export interface CardProps {
  children: ReactNode;
  pad?: "none" | "sm" | "md";
  dark?: boolean;
  className?: string;
}

const pads = { none: "", sm: "p-4", md: "p-6" };

export function Card({ children, pad = "md", dark = false, className = "" }: CardProps): ReactNode {
  return <div className={`card-modern ${dark ? "data-panel text-text-primary" : ""} ${pads[pad]} ${className}`}>{children}</div>;
}

export interface CardHeaderProps {
  children: ReactNode;
  right?: ReactNode;
  look?: "plain" | "line" | "inset";
  className?: string;
}

const looks = {
  plain: "mb-4",
  line: "border-b border-border-default px-6 py-4",
  inset: "px-6 pb-2 pt-6",
};

export function CardHeader({ children, right, look = "plain", className = "" }: CardHeaderProps) {
  if (right) {
    return (
      <div className={`${looks[look]} flex flex-wrap items-center justify-between gap-3 ${className}`}>
        <div className="min-w-0">{children}</div>
        {right}
      </div>
    );
  }
  return <div className={`${looks[look]} ${className}`}>{children}</div>;
}

export function CardTitle({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <h3 className={`font-display text-base font-semibold text-text-primary ${className}`}>{children}</h3>;
}

export function CardDescription({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <p className={`mt-1 text-xs text-text-muted ${className}`}>{children}</p>;
}

export function CardContent({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <div className={className}>{children}</div>;
}

export function CardFooter({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <div className={`pt-4 mt-4 border-t border-border-default ${className}`}>{children}</div>;
}
