// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { editor } from 'monaco-editor';
import type { ResolvedTheme } from '@reifydb/ui';

export type RqlTokenKind = 'text' | 'punctuation' | 'comment' | 'keyword' | 'function' | 'type' | 'string' | 'number' | 'variable';

type Palette = Record<RqlTokenKind | 'bg' | 'line' | 'selection', string>;

export const RQL_THEME: Record<ResolvedTheme, string> = { day: 'rql-day', night: 'rql-night' };

export const EDITOR_FONT = "'IBM Plex Mono', monospace";

export const TOKEN_KIND: Record<string, RqlTokenKind> = {
  '': 'text',
  keyword: 'keyword',
  function: 'function',
  type: 'type',
  string: 'string',
  number: 'number',
  constant: 'number',
  variable: 'variable',
  'variable.predefined': 'variable',
  namespace: 'punctuation',
  operator: 'punctuation',
  delimiter: 'punctuation',
  bracket: 'punctuation',
  comment: 'comment',
};

const DAY: Palette = {
  bg: '#fafaf8',
  line: '#efefec',
  selection: '#d5dbe2',
  text: '#1d1f20',
  punctuation: '#444748',
  comment: '#5b5e5f',
  keyword: '#1746b8',
  function: '#8a1cae',
  type: '#0c6c9c',
  string: '#00545a',
  number: '#a3195f',
  variable: '#5f50c4',
};

const NIGHT: Palette = {
  bg: '#17191a',
  line: '#202324',
  selection: '#3c4142',
  text: '#ecede9',
  punctuation: '#c4c6c3',
  comment: '#a6a9a7',
  keyword: '#abd7fd',
  function: '#e491fd',
  type: '#23c5e7',
  string: '#32f0d1',
  number: '#feb0d0',
  variable: '#9babfd',
};

const FONT_STYLE: Partial<Record<RqlTokenKind, string>> = { keyword: 'bold', comment: 'italic' };

function themeOf(base: 'vs' | 'vs-dark', palette: Palette): editor.IStandaloneThemeData {
  return {
    base,
    inherit: false,
    rules: Object.entries(TOKEN_KIND).map(([token, kind]) => ({ token, foreground: palette[kind].slice(1), fontStyle: FONT_STYLE[kind] })),
    colors: {
      'editor.background': palette.bg,
      'editor.foreground': palette.text,
      'editor.lineHighlightBackground': palette.line,
      'editor.selectionBackground': palette.selection,
      'editorCursor.foreground': palette.text,
      'editorLineNumber.foreground': palette.comment,
      'editorLineNumber.activeForeground': palette.text,
      'editorBracketMatch.background': palette.selection,
      'editorBracketMatch.border': palette.selection,
      'editorBracketHighlight.foreground1': palette.punctuation,
      'editorBracketHighlight.foreground2': palette.punctuation,
      'editorBracketHighlight.foreground3': palette.punctuation,
      'editorBracketHighlight.foreground4': palette.punctuation,
      'editorBracketHighlight.foreground5': palette.punctuation,
      'editorBracketHighlight.foreground6': palette.punctuation,
      'editorBracketHighlight.unexpectedBracket.foreground': palette.text,
    },
  };
}

export const rqlThemes: Record<ResolvedTheme, editor.IStandaloneThemeData> = { day: themeOf('vs', DAY), night: themeOf('vs-dark', NIGHT) };
