// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { RQL_THEME, rqlThemes } from '../../src/monaco/themes';
import { registerRqlLanguage } from '../../src/monaco/register';

const css = readFileSync(new URL('../../../ui/src/styles/theme.css', import.meta.url), 'utf8');
const pairs = [...css.matchAll(/--color-([\w-]+): light-dark\((#[0-9a-f]{6}), (#[0-9a-f]{6})\);/g)];
const shared = { day: new Map(pairs.map((m) => [m[1], m[2]])), night: new Map(pairs.map((m) => [m[1], m[3]])) };

describe.each(['day', 'night'] as const)('code theme by %s', (time) => {
  const theme = rqlThemes[time];
  const color = (name: string) => shared[time].get(name);
  const rule = (token: string) => theme.rules.find((r) => r.token === token);
  const used = [...theme.rules.flatMap((r) => (r.foreground ? [`#${r.foreground}`] : [])), ...Object.values(theme.colors)].map((c) => c.toLowerCase());

  it('has the right base and takes nothing from the editor defaults', () => {
    // With inherit on, any token without a rule falls back to a default colour.
    expect(theme.base).toBe(time === 'day' ? 'vs' : 'vs-dark');
    expect(theme.inherit).toBe(false);
  });

  it('only uses the shared code colours of its own time of day', () => {
    // The editor cannot read css variables, so its copies must be checked or they drift.
    const allowed = new Set([...shared[time]].filter(([name]) => name.startsWith('syntax-')).map(([, c]) => c));
    expect(used.length).toBeGreaterThan(0);
    expect(used.filter((c) => !allowed.has(c))).toEqual([]);
  });

  it('sits on the same background as the box around it', () => {
    // Without the same value the code area shows as a second box.
    expect(theme.colors['editor.background']).toBe(color('syntax-bg'));
  });

  it.each([
    ['keyword', 'keyword'], ['function', 'function'], ['type', 'type'], ['string', 'string'], ['number', 'number'], ['constant', 'number'],
    ['variable', 'variable'], ['variable.predefined', 'variable'], ['namespace', 'punctuation'], ['operator', 'punctuation'], ['delimiter', 'punctuation'], ['comment', 'comment'],
  ])('shows %s in the %s colour', (token, name) => {
    // A token without its rule silently falls back to plain text.
    expect(`#${rule(token)?.foreground}`).toBe(color(`syntax-${name}`));
  });

  it('gives all six bracket levels a colour', () => {
    // A level without a colour falls back to the editor's yellow, pink or blue.
    const levels = [1, 2, 3, 4, 5, 6].map((n) => theme.colors[`editorBracketHighlight.foreground${n}`]);
    expect(levels.filter((c) => c === undefined)).toEqual([]);
  });

  it('keywords are bold and comments are not upright', () => {
    // Readers who cannot tell the colours apart must still see the structure of a query.
    expect(rule('keyword')?.fontStyle).toContain('bold');
    expect(rule('comment')?.fontStyle).toContain('italic');
  });
});

it('both themes are registered under the names the editors ask for', () => {
  // An unknown theme name silently shows the editor's white default.
  const themes = new Map<string, unknown>();
  registerRqlLanguage({
    languages: { register: () => {}, setMonarchTokensProvider: () => {}, setLanguageConfiguration: () => {} },
    editor: { defineTheme: (name: string, theme: unknown) => themes.set(name, theme) },
  } as never);
  expect([...themes]).toEqual([[RQL_THEME.day, rqlThemes.day], [RQL_THEME.night, rqlThemes.night]]);
  expect(rqlThemes.day).not.toEqual(rqlThemes.night);
});
