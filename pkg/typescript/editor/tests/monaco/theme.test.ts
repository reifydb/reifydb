// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { RQL_THEME, rqlTheme } from '../../src/monaco/themes';
import { registerRqlLanguage } from '../../src/monaco/register';

const css = readFileSync(new URL('../../../ui/src/styles/theme.css', import.meta.url), 'utf8');
const night = new Map([...css.matchAll(/--color-([\w-]+): light-dark\(#[0-9a-f]{6}, (#[0-9a-f]{6})\);/g)].map((m) => [m[1], m[2]]));
const used = [...rqlTheme.rules.flatMap((r) => (r.foreground ? [`#${r.foreground}`] : [])), ...Object.values(rqlTheme.colors)];

describe('code theme', () => {
  it('is dark and takes nothing from the editor defaults', () => {
    // With inherit on, any token without a rule falls back to a default colour, otherwise types turn teal.
    expect(rqlTheme.base).toBe('vs-dark');
    expect(rqlTheme.inherit).toBe(false);
  });

  it('only uses the night colours of the shared list', () => {
    // The editor cannot read css variables, so its copies must be checked or they drift.
    const allowed = new Set(night.values());
    expect(used.length).toBeGreaterThan(0);
    expect(used.map((c) => c.toLowerCase()).filter((c) => !allowed.has(c))).toEqual([]);
  });

  it('sits on the same background as the box around it', () => {
    // Without the same value the code area shows as a second box.
    expect(rqlTheme.colors['editor.background']).toBe(night.get('bg-secondary'));
  });

  it('never uses amber or a status colour', () => {
    // Amber must only mean "just changed", and red and green are kept for prices and status.
    const kept = new Set(['live', 'mark', 'on-mark', 'state-change', 'state-delete', 'status-success', 'status-warning', 'status-error'].map((n) => night.get(n)));
    expect(used.length).toBeGreaterThan(0);
    expect(used.filter((c) => kept.has(c.toLowerCase()))).toEqual([]);
  });

  it('gives all six bracket levels a colour', () => {
    // A level without a colour falls back to the editor's yellow, pink or blue.
    const levels = [1, 2, 3, 4, 5, 6].map((n) => rqlTheme.colors[`editorBracketHighlight.foreground${n}`]);
    expect(levels.filter((c) => c === undefined)).toEqual([]);
  });

  it('keywords are bold', () => {
    // In greys only, weight is what tells a keyword from a name.
    expect(rqlTheme.rules.find((r) => r.token === 'keyword')?.fontStyle).toContain('bold');
  });

  it('is registered under the name the editors ask for', () => {
    // An unknown theme name silently shows the editor's white default.
    const themes = new Map<string, unknown>();
    registerRqlLanguage({
      languages: { register: () => {}, setMonarchTokensProvider: () => {}, setLanguageConfiguration: () => {} },
      editor: { defineTheme: (name: string, theme: unknown) => themes.set(name, theme) },
    } as never);
    expect([...themes]).toEqual([[RQL_THEME, rqlTheme]]);
  });
});
