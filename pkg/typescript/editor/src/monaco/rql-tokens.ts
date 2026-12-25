// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { tokenizeRql } from '@reifydb/core';
import { TOKEN_KIND, type RqlTokenKind } from './themes';

export interface RqlToken {
  text: string;
  kind: RqlTokenKind;
}

export function rqlTokens(code: string): RqlToken[] {
  return code.split('\n').flatMap((line, index) => {
    const tokens = tokenizeRql(line).map(({ kind, start, end }) => ({ text: line.slice(start, end), kind: TOKEN_KIND[kind] ?? 'text' }));
    return index === 0 ? tokens : [{ text: '\n', kind: 'text' as const }, ...tokens];
  });
}
