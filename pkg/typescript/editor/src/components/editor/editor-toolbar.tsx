// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { RunButton } from '../run-button';
import type { ConnectionStatus } from '../connection/connection-panel';
import type { TransactionType } from '../../types';

interface EditorToolbarProps {
  onRun: () => void;
  onClear: () => void;
  isExecuting: boolean;
  connectionLabel: string;
  connectionStatus: ConnectionStatus;
  connectionLocked?: boolean;
  onToggleConnectionPanel: () => void;
  connectionMode: 'wasm' | 'websocket';
  transactionType: TransactionType;
  transactionTypes: readonly TransactionType[];
  onTransactionTypeChange: (type: TransactionType) => void;
}

export function EditorToolbar({
  onRun,
  onClear,
  isExecuting,
  connectionLabel,
  connectionStatus,
  connectionLocked,
  onToggleConnectionPanel,
  connectionMode,
  transactionType,
  transactionTypes,
  onTransactionTypeChange,
}: EditorToolbarProps) {
  const showTxSelector = connectionMode === 'websocket' && transactionTypes.length > 1;
  return (
    <div className="rdb-editor-toolbar">
      <div className="rdb-editor-toolbar__left">
        {connectionLocked ? (
          <span className="rdb-editor-toolbar__connection rdb-editor-toolbar__connection--locked">
            <span className={`rdb-editor-toolbar__connection-dot rdb-editor-toolbar__connection-dot--${connectionStatus}`}>●</span>
            <span>{connectionLabel}</span>
          </span>
        ) : (
          <button
            className="rdb-editor-toolbar__connection"
            onClick={onToggleConnectionPanel}
          >
            <span className={`rdb-editor-toolbar__connection-dot rdb-editor-toolbar__connection-dot--${connectionStatus}`}>●</span>
            <span>{connectionLabel}</span>
          </button>
        )}
        {showTxSelector && (
          <div className="rdb-editor-toolbar__tx-type">
            {transactionTypes.map((t) => (
              <button
                key={t}
                className={`rdb-editor-toolbar__tx-type-btn${t === transactionType ? ' rdb-editor-toolbar__tx-type-btn--active' : ''}`}
                onClick={() => onTransactionTypeChange(t)}
              >
                {t}
              </button>
            ))}
          </div>
        )}
      </div>
      <div className="rdb-editor-toolbar__actions">
        <button
          className="rdb-text-btn"
          onClick={onClear}
          disabled={isExecuting}
        >
          clear
        </button>
        <RunButton onRun={onRun} disabled={isExecuting} busyLabel={isExecuting ? 'Running...' : undefined} />
      </div>
    </div>
  );
}
