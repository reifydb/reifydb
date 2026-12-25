// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useRef } from 'react';
import Editor, { type OnMount } from '@monaco-editor/react';
import type { editor } from 'monaco-editor';
import { useTheme } from '@reifydb/ui';
import { measureEditorFont, registerRqlLanguage } from '../../monaco/register';
import { EDITOR_FONT, RQL_THEME } from '../../monaco/themes';

interface QueryEditorProps {
  code: string;
  onChange: (code: string) => void;
  onRun: () => void;
}

export function QueryEditor({ code, onChange, onRun }: QueryEditorProps) {
  const { resolved } = useTheme();
  const editorRef = useRef<editor.IStandaloneCodeEditor | null>(null);
  const onRunRef = useRef(onRun);
  onRunRef.current = onRun;

  const handleMount: OnMount = (editor, monaco) => {
    editorRef.current = editor;
    void measureEditorFont(monaco);

    editor.addAction({
      id: 'run-query',
      label: 'Run Query',
      keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter],
      run: () => {
        onRunRef.current();
      },
    });
  };

  const handleBeforeMount = (monaco: typeof import('monaco-editor')) => {
    registerRqlLanguage(monaco);
  };

  return (
    <Editor
      height="100%"
      language="rql"
      theme={RQL_THEME[resolved]}
      value={code}
      onChange={(value) => onChange(value || '')}
      beforeMount={handleBeforeMount}
      onMount={handleMount}
      options={{
        minimap: { enabled: false },
        lineNumbers: 'on',
        glyphMargin: false,
        folding: true,
        lineDecorationsWidth: 16,
        lineNumbersMinChars: 3,
        scrollBeyondLastLine: false,
        scrollbar: { vertical: 'auto', horizontal: 'auto' },
        overviewRulerLanes: 0,
        hideCursorInOverviewRuler: true,
        overviewRulerBorder: false,
        renderLineHighlight: 'line',
        fontFamily: EDITOR_FONT,
        fontSize: 13,
        lineHeight: 20,
        padding: { top: 12, bottom: 12 },
        wordWrap: 'on',
        automaticLayout: true,
      }}
    />
  );
}
