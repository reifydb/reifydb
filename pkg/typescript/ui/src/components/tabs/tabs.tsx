// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useState, useEffect } from "react";

export interface Tab {
  value: string;
  label: string;
}

export interface TabsProps {
  tabs: Tab[];
  value: string;
  onChange: (value: string) => void;
  className?: string;
}

function useIsMobile() {
  const [isMobile, setIsMobile] = useState(() =>
    typeof window !== "undefined" ? window.matchMedia("(max-width: 767px)").matches : false
  );

  useEffect(() => {
    const mq = window.matchMedia("(max-width: 767px)");
    const handler = (e: MediaQueryListEvent) => setIsMobile(e.matches);
    mq.addEventListener("change", handler);
    return () => mq.removeEventListener("change", handler);
  }, []);

  return isMobile;
}

export function Tabs({ tabs, value, onChange, className = "" }: TabsProps) {
  const isMobile = useIsMobile();

  if (isMobile) {
    return (
      <select
        value={value}
        onChange={(e) => onChange(e.target.value)}
        className={`w-full min-h-11 pointer-fine:min-h-0 rounded-sm bg-bg-tertiary px-3 py-1.5 font-mono text-sm font-semibold text-text-primary outline-none ${className}`}
      >
        {tabs.map((tab) => (
          <option key={tab.value} value={tab.value}>
            {tab.label}
          </option>
        ))}
      </select>
    );
  }

  return (
    <div className={`flex gap-4 ${className}`}>
      {tabs.map((tab) => (
        <button
          key={tab.value}
          onClick={() => onChange(tab.value)}
          className={`min-h-11 pointer-fine:min-h-0 min-w-11 pointer-fine:min-w-0 border-b pb-1 font-mono text-xs
            ${
              value === tab.value
                ? "border-action text-text-primary"
                : "border-transparent text-text-muted hover:text-text-secondary"
            }`}
        >
          {tab.label}
        </button>
      ))}
    </div>
  );
}
