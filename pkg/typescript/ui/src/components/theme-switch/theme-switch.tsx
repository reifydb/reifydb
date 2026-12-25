// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import { useTheme } from "../../theme/index.js";
import { systemTheme } from "../../theme/theme.js";

export interface ThemeSwitchProps {
  className?: string;
}

export function ThemeSwitch({ className = "" }: ThemeSwitchProps): ReactNode {
  const { resolved, set } = useTheme();
  const next = resolved === "day" ? "night" : "day";
  const label = `Switch to ${next}`;
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      onClick={() => set(next === systemTheme() ? "system" : next)}
      className={`inline-flex size-11 shrink-0 items-center justify-center rounded-sm border border-border-default text-text-secondary hover:bg-bg-tertiary hover:text-text-primary focus-visible:outline-2 focus-visible:outline-action pointer-fine:size-9 ${className}`}
    >
      <svg aria-hidden="true" width="18" height="18" viewBox="0 0 18 18" fill="none" strokeWidth="1.5">
        <path
          data-icon="sun"
          className="[stroke:light-dark(transparent,currentColor)]"
          d="M9 5.75a3.25 3.25 0 1 0 0 6.5a3.25 3.25 0 1 0 0-6.5zM9 1v2M9 15v2M1 9h2M15 9h2M3.34 3.34l1.42 1.42M13.24 13.24l1.42 1.42M3.34 14.66l1.42-1.42M13.24 4.76l1.42-1.42"
        />
        <path
          data-icon="moon"
          className="[stroke:light-dark(currentColor,transparent)]"
          d="M15.5 10.6A6.75 6.75 0 1 1 7.4 2.5a5.25 5.25 0 0 0 8.1 8.1z"
        />
      </svg>
    </button>
  );
}
