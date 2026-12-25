// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { rqlLanguageDefinition, rqlLanguageConfiguration } from './rql-language';
import { EDITOR_FONT, RQL_THEME, rqlThemes } from './themes';

let registered = false;

export function registerRqlLanguage(monaco: typeof import('monaco-editor')): void {
  if (registered) return;

  monaco.languages.register({ id: 'rql' });
  monaco.languages.setMonarchTokensProvider('rql', rqlLanguageDefinition);
  monaco.languages.setLanguageConfiguration('rql', rqlLanguageConfiguration);
  monaco.editor.defineTheme(RQL_THEME.day, rqlThemes.day);
  monaco.editor.defineTheme(RQL_THEME.night, rqlThemes.night);

  registered = true;
}

export async function measureEditorFont(monaco: typeof import('monaco-editor')): Promise<void> {
  await Promise.all([document.fonts.load(`13px ${EDITOR_FONT}`), document.fonts.load(`bold 13px ${EDITOR_FONT}`)]);
  monaco.editor.remeasureFonts();
}
