// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

interface TitleProps {
  title: string;
  text?: string;
  badge?: ReactNode;
  className?: string;
}

interface AppTitleProps extends TitleProps {
  size: "app";
  tag?: ReactNode;
}

interface SiteTitleProps extends TitleProps {
  size: "section" | "page";
  eyebrow?: string;
}

export type SectionHeaderProps = AppTitleProps | SiteTitleProps;

export function SectionHeader(props: SectionHeaderProps): ReactNode {
  const { title, text, badge, className = "" } = props;
  if (props.size === "app") {
    return (
      <header className={`flex flex-wrap items-center justify-between gap-4 ${className}`}>
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <h1 className="min-w-0 text-2xl font-bold tracking-tight wrap-anywhere text-text-primary">{title}</h1>
            {props.tag}
          </div>
          {text && <p className="mt-1 max-w-2xl text-sm text-text-secondary">{text}</p>}
        </div>
        {badge}
      </header>
    );
  }
  const page = props.size === "page";
  const Heading = page ? "h1" : "h2";
  return (
    <header className={`flex flex-wrap items-end justify-between gap-4 ${page ? "border-b border-border-default pb-6" : ""} ${className}`}>
      <div className="min-w-0">
        {props.eyebrow && <p className="mb-2 font-mono text-xs text-text-muted">{props.eyebrow}</p>}
        <Heading className={`text-balance text-text-primary ${page ? "text-3xl tracking-[-0.01em] sm:text-4xl" : "text-2xl font-bold tracking-tight"}`}>{title}</Heading>
        {text && <p className={`max-w-2xl text-text-secondary ${page ? "mt-3 leading-relaxed" : "mt-2 text-sm"}`}>{text}</p>}
      </div>
      {badge}
    </header>
  );
}
