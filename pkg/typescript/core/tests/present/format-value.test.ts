// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest';
import { formatValue } from '../../src';
import { decode } from '../../src/decoder';

describe('formatValue', () => {
  it('shows an enum variant without quotes', () => {
    // Quotes would read as part of the name, and only enums in the table would have them.
    expect(formatValue(decode({ type: { Enum: 'Status' }, value: 'inactive' }))).toBe('inactive');
  });

  it('keeps a list readable', () => {
    // A list is not text, so it must never lose its brackets.
    expect(formatValue(decode({ type: { List: 'Int32' }, value: ['1', '2'] }))).toBe('["1","2"]');
  });
});
