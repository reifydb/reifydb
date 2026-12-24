// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest';
import { toCsv, toJson } from '../src/format/copy';

describe('copying a result', () => {
  it('csv has a header line and one line per row', () => {
    // Without the header the columns cannot be told apart in a sheet.
    expect(toCsv([{ a: 1, b: 'x' }, { a: 2, b: 'y' }])).toBe('a,b\n1,x\n2,y');
  });

  it('csv quotes values with a comma, a quote or a line break', () => {
    // An unquoted comma shifts every column after it.
    expect(toCsv([{ a: 'x,y', b: 'say "hi"', c: 'one\ntwo' }])).toBe('a,b,c\n"x,y","say ""hi""","one\ntwo"');
  });

  it('csv quotes a column name with a comma', () => {
    // An unquoted name gives the header more columns than the rows.
    expect(toCsv([{ 'a,b': 1 }])).toBe('"a,b"\n1');
  });

  it('json keeps every column of every row', () => {
    // A dropped column is lost without a trace.
    expect(JSON.parse(toJson([{ a: 1, b: 'x' }, { a: 2, b: 'y' }]))).toEqual([{ a: '1', b: 'x' }, { a: '2', b: 'y' }]);
  });
});
