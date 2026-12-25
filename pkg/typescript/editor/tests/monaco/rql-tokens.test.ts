// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest';
// @ts-expect-error Monaco internal module - no type declarations
import { compile } from 'monaco-editor/esm/vs/editor/standalone/common/monarch/monarchCompile.js';
import { rqlLanguageDefinition } from '../../src/monaco/rql-language';
import { rqlTokens } from '../../src/monaco/rql-tokens';
import { TOKEN_KIND } from '../../src/monaco/themes';
import { tokenize } from './monarch-tokenizer';

const lexer = compile('rql', rqlLanguageDefinition);

const SAMPLES = [
  '# a comment\nfrom shop::orders',
  'create deferred view shop::revenue {\n  region: Utf8, revenue: Decimal(18, 2)\n} as {\n  from shop::orders\n  aggregate { revenue: math::sum(total) }\n  by { region }\n}',
  'let $limit = 100;\nfilter { id >= $limit and name != none }',
  'map { #rownum, short: text::upper(name) }',
  'call ns::add_user(1, "Ada");\ncall ns::add_user(2, \'Bob\')',
  'insert t [{ a: "with \\" inside", b: 1_000.5e-3, c: -2 }]',
  'filter { name == "never closed\nfrom next',
  'a::b::c::d(x)[1..3]',
  '',
  '\n\n  from t  \n',
];

function editorView(code: string): (string | undefined)[] {
  const lines = code.split('\n');
  const tokens = tokenize(lexer, code);
  return lines.flatMap((line, n) => {
    const own = tokens.filter((t) => t.line === n);
    return own.flatMap((t, i) => {
      let type = t.type.replace(/\.rql$/, '');
      while (!(type in TOKEN_KIND) && type.includes('.')) type = type.slice(0, type.lastIndexOf('.'));
      return [...line.slice(t.offset, own[i + 1]?.offset ?? line.length)].map((c) => (/\s/.test(c) ? 'space' : (TOKEN_KIND[type] ?? 'text')));
    });
  });
}

describe('read-only code', () => {
  it.each(SAMPLES)('colours every character like the editor: %j', (code) => {
    // Two highlighters drift, so the same query would look different in the docs and in the editor.
    const seen = rqlTokens(code).flatMap(({ text, kind }) => [...text].filter((c) => c !== '\n').map((c) => (/\s/.test(c) ? 'space' : kind)));
    expect(seen).toEqual(editorView(code));
  });

  it.each(SAMPLES)('loses no text: %j', (code) => {
    // A dropped character would show a query that does not run when it is copied.
    expect(rqlTokens(code).map((t) => t.text).join('')).toBe(code);
  });

  it('tells keywords, functions, types, text, numbers and variables apart', () => {
    // Comparing with the editor alone would pass if both had no colours at all.
    const kinds = new Map(rqlTokens('from t map { a: math::sum(b), c: "x", d: 7, e: $v, f: Utf8, g: none }').map((t) => [t.text, t.kind]));
    expect(Object.fromEntries(['from', 'sum', 'Utf8', '7', 'none', '$v'].map((w) => [w, kinds.get(w)]))).toEqual({ from: 'keyword', sum: 'function', Utf8: 'type', 7: 'number', none: 'number', $v: 'variable' });
  });
});
