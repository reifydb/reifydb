// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export interface SkeletonProps {
  className?: string;
}

export function Skeleton({ className = "" }: SkeletonProps) {
  return (
    <div
      className={`rounded-sm bg-bg-tertiary ${className}`}
    />
  );
}
