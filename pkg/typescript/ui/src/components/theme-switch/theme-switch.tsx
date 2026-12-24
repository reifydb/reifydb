// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useTheme, type ThemeChoice } from "../../theme/index.js";

export interface ThemeSwitchProps {
  className?: string;
}

const CHOICES: ThemeChoice[] = ["system", "day", "night"];

export function ThemeSwitch({ className = "" }: ThemeSwitchProps) {
  const { choice, set } = useTheme();
  return (
    <div role="group" aria-label="Theme" className={`inline-flex overflow-hidden rounded-sm border border-border-default ${className}`}>
      {CHOICES.map((option) => (
        <button
          key={option}
          type="button"
          aria-pressed={choice === option}
          onClick={() => set(option)}
          className={`h-11 px-3 font-mono text-xs pointer-fine:h-8 ${
            choice === option ? "bg-bg-elevated text-text-primary" : "text-text-muted hover:text-text-primary"
          }`}
        >
          {option}
        </button>
      ))}
    </div>
  );
}
