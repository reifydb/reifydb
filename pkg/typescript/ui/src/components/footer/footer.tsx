// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import { Brand } from "../brand/index.js";
import type { LinkItem } from "../link/index.js";
import { AppLink } from "../link/link.js";
import { StatusBar, type StatusBarItem } from "../status-bar/index.js";

export interface FooterColumn {
  title: string;
  items: LinkItem[];
}

export interface SocialLink {
  label: string;
  href: string;
  icon: ReactNode;
}

export interface FooterProps {
  brand: { name: string; href: string };
  text?: string;
  social?: SocialLink[];
  columns?: FooterColumn[];
  bottom?: StatusBarItem[];
}

export function Footer({ brand, text, social = [], columns = [], bottom = [] }: FooterProps): ReactNode {
  return (
    <footer className="border-t border-border-default bg-bg-secondary text-sm text-text-muted">
      <div className={`mx-auto grid max-w-7xl gap-8 px-4 sm:grid-cols-2 sm:px-6 lg:auto-cols-fr lg:grid-flow-col lg:grid-cols-none ${columns.length > 0 ? "py-10" : "py-6"}`}>
        <div className="sm:max-lg:col-span-2">
          <AppLink href={brand.href} className="inline-flex"><Brand name={brand.name} /></AppLink>
          {text && <p className="mt-3 max-w-xs">{text}</p>}
          {social.length > 0 && (
            <div className="-ml-2 mt-4 flex gap-1">
              {social.map((link) => (
                <AppLink key={link.label} href={link.href} aria-label={link.label} className="flex min-h-9 min-w-9 items-center justify-center text-text-secondary hover:bg-bg-tertiary hover:text-text-primary">{link.icon}</AppLink>
              ))}
            </div>
          )}
        </div>
        {columns.map((column) => (
          <div key={column.title}>
            <p className="mb-3 border-b border-dashed border-border-default pb-2 font-semibold text-text-primary">{column.title}</p>
            <ul aria-label={column.title} className="space-y-2.5">
              {column.items.map((item) => (
                <li key={item.label}>{item.href === undefined ? item.label : <AppLink href={item.href} className="hover:text-text-primary">{item.label}</AppLink>}</li>
              ))}
            </ul>
          </div>
        ))}
      </div>
      {bottom.length > 0 && <StatusBar className="justify-center" items={bottom} />}
    </footer>
  );
}
