// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

interface SectionBarProps {
  size?: "bar";
  title: string;
  badge?: ReactNode;
  className?: string;
}

interface SectionTitleProps {
  size: "section" | "page";
  title: string;
  eyebrow?: string;
  text?: string;
  badge?: ReactNode;
  className?: string;
}

export type SectionHeaderProps = SectionBarProps | SectionTitleProps;

export function SectionHeader(props: SectionHeaderProps) {
  if (props.size === "section" || props.size === "page") {
    const { size, title, eyebrow, text, badge, className = "" } = props;
    const page = size === "page";
    const Heading = page ? "h1" : "h2";
    return (
      <header className={`flex flex-wrap items-end justify-between gap-4 ${page ? "border-b border-border-default pb-6" : ""} ${className}`}>
        <div className="min-w-0">
          {eyebrow && <p className="mb-2 font-mono text-xs text-text-muted">{eyebrow}</p>}
          <Heading className={`text-balance text-text-primary ${page ? "text-3xl tracking-[-0.01em] sm:text-4xl" : "text-2xl font-bold tracking-tight"}`}>{title}</Heading>
          {text && <p className={`max-w-2xl text-text-secondary ${page ? "mt-3 leading-relaxed" : "mt-2 text-sm"}`}>{text}</p>}
        </div>
        {badge}
      </header>
    );
  }
  const { title, badge, className = "" } = props;
  return (
    <div className={`flex items-center justify-between bg-bg-tertiary px-3 py-2.5 rounded-md ${className}`}>
      <span className="text-xs font-semibold text-text-secondary">{title}</span>
      {badge}
    </div>
  );
}
