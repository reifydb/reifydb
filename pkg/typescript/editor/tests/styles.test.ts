// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8');
const css = read('../src/styles/tokens.css') + read('../src/styles/editor.css');
const shared = read('../../ui/src/styles/theme.css');

describe('editor styles', () => {
  it('has no fixed colour', () => {
    // A fixed colour never follows a change in the shared list.
    expect(css.match(/#[0-9a-f]{3,8}\b|\brgba?\(/gi) ?? []).toEqual([]);
  });

  it('has no colour names or themes of its own', () => {
    // A second set of names lets each site drift from the shared look.
    expect([...new Set(css.match(/--rdb-color-[\w-]+|\.rdb-theme-[\w-]+/g) ?? [])]).toEqual([]);
  });

  it('only names colours, fonts and corners that exist', () => {
    // A name without a value silently drops the whole line.
    const names = [...new Set([...css.matchAll(/var\((--(?:color|font|radius)-[\w-]+)/g)].map((m) => m[1]))];
    expect(names.length).toBeGreaterThan(0);
    expect(names.filter((n) => !shared.includes(`${n}:`))).toEqual([]);
  });
});
