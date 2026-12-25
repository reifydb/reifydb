// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export interface CardProps {
  children: ReactNode;
  className?: string;
}

export function Card({ children, className = "" }: CardProps) {
  return (
    <div className={`glass-card p-6 ${className}`}>
      {children}
    </div>
  );
}

export interface CardHeaderProps extends CardProps {
  right?: ReactNode;
}

export function CardHeader({ children, right, className = "" }: CardHeaderProps) {
  if (right) {
    return (
      <div className={`mb-4 flex flex-wrap items-center justify-between gap-3 ${className}`}>
        <div className="min-w-0">{children}</div>
        {right}
      </div>
    );
  }
  return <div className={`mb-4 ${className}`}>{children}</div>;
}

export function CardTitle({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <h3 className={`text-sm font-medium text-text-primary ${className}`}>{children}</h3>;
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
