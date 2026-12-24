// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest';
import { formatValue, type Type } from '../../src';
import { decode } from '../../src/decoder';

describe('formatValue', () => {
  it('shows an enum variant without quotes', () => {
    // Quotes would read as part of the name, and only enums in the table would have them.
    expect(formatValue(decode({ type: { Enum: 'Status' }, value: 'inactive' }))).toBe('inactive');
  });

  it('keeps a list readable', () => {
    // Quoted numbers would read as text, and a list without brackets would read as one value.
    expect(formatValue(decode({ type: { List: 'Int32' }, value: ['1', '2'] }))).toBe('[1, 2]');
  });

  it('shows a list of text like the engine prints it', () => {
    // Every surface must show the same text for one value, otherwise the docs and the console disagree.
    expect(formatValue(decode({ type: { List: 'Utf8' }, value: ['a', 'b'] }))).toBe('[a, b]');
  });

  it('shows a record like the engine prints it, also inside a list', () => {
    // A nested value must never fall back to quoted JSON.
    const record: Type = { Record: [{ name: 'a', type: 'Int32' }] };
    expect(formatValue(decode({ type: record, value: { a: '1' } }))).toBe('{a: 1}');
    expect(formatValue(decode({ type: { List: record }, value: [{ a: '1' }] }))).toBe('[{a: 1}]');
  });
});
