// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react';

interface ResultSummaryProps {
  rowCount: number;
  executionTime: number;
}

export function ResultSummary({ rowCount, executionTime }: ResultSummaryProps): ReactNode {
  return (
    <div className="rdb-summary">
      <span className="rdb-summary__count">{`${rowCount} ${rowCount === 1 ? 'row' : 'rows'}`}</span>
      <span>{`${executionTime} ms`}</span>
    </div>
  );
}
