// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react';

interface RunButtonProps {
  onRun: () => void;
  disabled: boolean;
  busyLabel?: string;
}

export function RunButton({ onRun, disabled, busyLabel }: RunButtonProps): ReactNode {
  return (
    <button className="rdb-run" onClick={onRun} disabled={disabled}>
      {busyLabel ? (
        <>
          <span className="rdb-run__spinner" />
          {busyLabel}
        </>
      ) : (
        <>
          Run
          <span className="rdb-run__hint">ctrl+enter</span>
        </>
      )}
    </button>
  );
}
