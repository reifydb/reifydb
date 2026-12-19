// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";

export interface FrameProps {
  legend?: ReactNode;
  tone?: "plain" | "core";
  className?: string;
  children: ReactNode;
}

export function Frame({ legend, tone = "plain", className = "", children }: FrameProps) {
  return (
    <div className={`frame ${tone === "core" ? "frame--core" : ""} ${className}`}>
      {legend && <span className="frame__legend">{legend}</span>}
      {children}
    </div>
  );
}
