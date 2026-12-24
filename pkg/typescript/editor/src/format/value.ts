// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { NONE_PRESENTATION, formatValue, valueRole } from '@reifydb/core';

export { formatValue };

export interface ValueStyle {
  color?: string;
  italic?: boolean;
}

const NONE_STYLE: ValueStyle = {
  color: NONE_PRESENTATION.muted ? 'var(--color-text-muted)' : undefined,
  italic: NONE_PRESENTATION.italic,
};

export function getValueStyle(value: unknown): ValueStyle {
  return valueRole(value) === 'none' ? NONE_STYLE : {};
}
