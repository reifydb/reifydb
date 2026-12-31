// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import type { Diagnostic } from '@reifydb/core';
import { ResultsError } from '../src/components/results/results-error';

const CALL = 'CALL graphql::import($1, $2)';
const FILE = 'type Trade @table {\n  Huge: Huge!\n}';
const CREATED = 'create table demo::trade { price: huge }';

function shown(diagnostic: Diagnostic): string {
  const html = renderToStaticMarkup(createElement(ResultsError, { message: '', diagnostic }));
  return html
    .replace(/<[^>]+>/g, '')
    .replace(/&quot;/g, '"')
    .replace(/&#x27;/g, "'")
    .replace(/&gt;/g, '>')
    .replace(/&lt;/g, '<')
    .replace(/&amp;/g, '&');
}

const wrong: Diagnostic = {
  code: 'GRAPHQL_002',
  message: "unknown type 'Huge'",
  rql: CALL,
  notes: [],
  fragment: { text: 'Huge', line: 2, column: 9, source: FILE },
};

describe('results error', () => {
  it('draws a graphql error on the graphql text', () => {
    // the first Huge is the name of the field, only the second one is wrong
    const text = shown(wrong);
    expect(text).toContain('GRAPHQL\n  2 │   Huge: Huge!\n    │         ~~~~\n');
    expect(text).not.toContain('CALL');
  });

  it('draws the cause of a graphql error on its own text', () => {
    // the cause points into the created RQL, on the call its place marks a random word
    const text = shown({
      ...wrong,
      code: 'GRAPHQL_003',
      cause: {
        code: 'CA_001',
        message: 'unknown type',
        rql: CALL,
        notes: [],
        fragment: { text: 'huge', line: 1, column: 35, source: CREATED },
      },
    });
    expect(text).toContain(`1 │ ${CREATED}\n      │ ${' '.repeat(34)}~~~~`);
    expect(text).not.toContain('CALL');
  });

  it('draws every other error on the rql, at its column', () => {
    // an underline on the first equal word marks code that is right
    const rql = 'from t map { t, x: t }';
    const text = shown({
      code: 'CA_002',
      message: 'unknown column',
      rql,
      notes: [],
      fragment: { text: 't', line: 1, column: 20 },
    });
    expect(text).toContain(`RQL\n  1 │ ${rql}\n    │ ${' '.repeat(19)}~\n`);
  });
});
