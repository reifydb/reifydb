// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { editor } from 'monaco-editor';

export const RQL_THEME = 'rql';

export const EDITOR_FONT = "'IBM Plex Mono', monospace";

const BACKGROUND = '#232627';
const LINE = '#292d2e';
const SELECTION = '#3c4142';
const TEXT = '#d6d7d3';
const SECONDARY = '#b7b9b6';
const MUTED = '#9a9d9b';

const ink = (color: string) => color.slice(1);

export const rqlTheme: editor.IStandaloneThemeData = {
  base: 'vs-dark',
  inherit: false,
  rules: [
    { token: 'keyword', foreground: ink(TEXT), fontStyle: 'bold' },
    { token: 'string', foreground: ink(SECONDARY) },
    { token: 'number', foreground: ink(SECONDARY) },
    { token: 'constant', foreground: ink(SECONDARY) },
    { token: 'operator', foreground: ink(SECONDARY) },
    { token: 'delimiter', foreground: ink(SECONDARY) },
    { token: 'type', foreground: ink(MUTED) },
    { token: 'comment', foreground: ink(MUTED), fontStyle: 'italic' },
  ],
  colors: {
    'editor.background': BACKGROUND,
    'editor.foreground': TEXT,
    'editor.lineHighlightBackground': LINE,
    'editor.selectionBackground': SELECTION,
    'editorCursor.foreground': TEXT,
    'editorLineNumber.foreground': MUTED,
    'editorLineNumber.activeForeground': SECONDARY,
    'editorBracketMatch.background': SELECTION,
    'editorBracketMatch.border': SELECTION,
    'editorBracketHighlight.foreground1': SECONDARY,
    'editorBracketHighlight.foreground2': SECONDARY,
    'editorBracketHighlight.foreground3': SECONDARY,
    'editorBracketHighlight.foreground4': SECONDARY,
    'editorBracketHighlight.foreground5': SECONDARY,
    'editorBracketHighlight.foreground6': SECONDARY,
    'editorBracketHighlight.unexpectedBracket.foreground': TEXT,
  },
};
