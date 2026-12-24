// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Plugin } from "vite";
import { THEME_SCRIPT } from "./theme/index.js";

const PAGE_DAY = "#e8e8e4";
const PAGE_NIGHT = "#1b1d1e";

export function themeHead(): Plugin {
  return {
    name: "reifydb-theme-head",
    transformIndexHtml: () => [
      { tag: "script", children: THEME_SCRIPT, injectTo: "head-prepend" },
      { tag: "meta", attrs: { name: "color-scheme", content: "light dark" }, injectTo: "head-prepend" },
      { tag: "meta", attrs: { name: "theme-color", media: "(prefers-color-scheme: light)", content: PAGE_DAY }, injectTo: "head-prepend" },
      { tag: "meta", attrs: { name: "theme-color", media: "(prefers-color-scheme: dark)", content: PAGE_NIGHT }, injectTo: "head-prepend" },
    ],
  };
}
