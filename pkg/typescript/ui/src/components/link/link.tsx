// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createContext, useContext, type ComponentType, type ReactNode } from "react";

export interface LinkItem {
  label: string;
  href?: string;
  description?: string;
  current?: boolean;
}

export interface NavGroup {
  label: string;
  items: NavEntry[];
  open?: boolean;
}

export type NavEntry = LinkItem | NavGroup;

export interface AppLinkProps {
  href: string;
  className?: string;
  children?: ReactNode;
  onClick?: () => void;
  role?: string;
  tabIndex?: number;
  "aria-current"?: "page";
}

export interface LinkProviderProps {
  link: ComponentType<AppLinkProps>;
  path: string;
  children: ReactNode;
}

export type CurrentRule = "exact" | "start";

const LinkContext = createContext<{ link?: ComponentType<AppLinkProps>; path?: string }>({});

export function LinkProvider({ link, path, children }: LinkProviderProps): ReactNode {
  return <LinkContext.Provider value={{ link, path }}>{children}</LinkContext.Provider>;
}

const hasScheme = (href: string) => /^([a-z][a-z0-9+.-]*:|\/\/)/i.test(href);
const isOtherSite = (href: string) => /^(https?:)?\/\//i.test(href);

export function AppLink(props: AppLinkProps): ReactNode {
  const { link: Link = "a" } = useContext(LinkContext);
  if (isOtherSite(props.href)) return <a {...props} target="_blank" rel="noopener noreferrer" />;
  if (hasScheme(props.href)) return <a {...props} />;
  return <Link {...props} />;
}

export function usePath(): string | undefined {
  return useContext(LinkContext).path;
}

const trim = (path: string) => path.replace(/\/+$/, "") || "/";

export function isCurrent(path: string | undefined, item: LinkItem, rule: CurrentRule): boolean {
  if (item.current !== undefined) return item.current;
  if (path === undefined || item.href === undefined || hasScheme(item.href)) return false;
  const here = trim(path);
  const there = trim(item.href);
  return here === there || (rule === "start" && there !== "/" && here.startsWith(`${there}/`));
}
