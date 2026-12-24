// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useSyncExternalStore } from "react";

export type ThemeChoice = "system" | "day" | "night";
export type ResolvedTheme = "day" | "night";

export interface Theme {
  choice: ThemeChoice;
  resolved: ResolvedTheme;
  set: (choice: ThemeChoice) => void;
}

export const THEME_STORAGE_KEY = "theme";

export const THEME_SCRIPT: string = `(function(){try{var t=localStorage.getItem("${THEME_STORAGE_KEY}");if(t==="day"||t==="night")document.documentElement.dataset.theme=t}catch(e){}})()`;

const NIGHT_QUERY = "(prefers-color-scheme: dark)";
const listeners = new Set<() => void>();

function readChoice(): ThemeChoice {
  const forced = document.documentElement.dataset.theme;
  return forced === "day" || forced === "night" ? forced : "system";
}

function readResolved(): ResolvedTheme {
  const choice = readChoice();
  if (choice !== "system") return choice;
  return window.matchMedia(NIGHT_QUERY).matches ? "night" : "day";
}

function subscribe(notify: () => void): () => void {
  const system = window.matchMedia(NIGHT_QUERY);
  listeners.add(notify);
  system.addEventListener("change", notify);
  return () => {
    listeners.delete(notify);
    system.removeEventListener("change", notify);
  };
}

function save(choice: ThemeChoice) {
  try {
    localStorage.setItem(THEME_STORAGE_KEY, choice);
  } catch {
    return;
  }
}

function setChoice(choice: ThemeChoice) {
  if (choice === "system") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = choice;
  save(choice);
  listeners.forEach((notify) => notify());
}

export function useTheme(): Theme {
  const choice = useSyncExternalStore(subscribe, readChoice, () => "system" as const);
  const resolved = useSyncExternalStore(subscribe, readResolved, () => "day" as const);
  return { choice, resolved, set: setChoice };
}

export function resolveColor(name: `--color-${string}`, element: Element): string {
  if (getComputedStyle(element).getPropertyValue(name).trim() === "") throw new Error(`unknown colour ${name}`);
  const probe = document.createElement("span");
  probe.style.color = `var(${name})`;
  element.append(probe);
  const color = getComputedStyle(probe).color;
  probe.remove();
  return color;
}
