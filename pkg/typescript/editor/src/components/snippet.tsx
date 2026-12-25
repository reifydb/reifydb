// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useState, useCallback, useEffect, useRef } from 'react';
import Editor, { type OnMount } from '@monaco-editor/react';
import type { editor } from 'monaco-editor';
import { measureEditorFont, registerRqlLanguage } from '../monaco/register';
import { SnippetResults } from './snippet-results';
import { SnippetError } from './snippet-error';
import { RunButton } from './run-button';
import { ResultSummary } from './results/result-summary';
import { SplitPane } from './layout/split-pane';
import type { Executor, ExecutionResult } from '../types';
import { EDITOR_FONT, RQL_THEME } from '../monaco/themes';
import { ExpectsError, useTheme } from '@reifydb/ui';

export interface SnippetProps {
  executor: Executor;
  initialCode: string;
  title?: string;
  expectsError?: string;
  description?: string;
  className?: string;
  readonly?: boolean;
  busyDelay?: number;
}

interface QueryResult {
  data: Record<string, unknown>[];
  error?: string;
  executionTime: number;
}

export function Snippet({
  executor,
  initialCode,
  title = 'reifydb playground',
  expectsError,
  description,
  className,
  readonly = false,
  busyDelay = 0,
}: SnippetProps) {
  const { resolved } = useTheme();
  const [code, setCode] = useState(initialCode);
  const [result, setResult] = useState<QueryResult | null>(null);
  const [isExecuting, setIsExecuting] = useState(false);
  const [isInitializing, setIsInitializing] = useState(false);
  const [busyShown, setBusyShown] = useState(false);
  const [copied, setCopied] = useState(false);
  const [isFullscreen, setIsFullscreen] = useState(false);
  const editorRef = useRef<editor.IStandaloneCodeEditor | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);
  const handleRunRef = useRef<() => void>(() => {});

  const [editorHeight, setEditorHeight] = useState(() => initialCode.split('\n').length * 20 + 24);

  const toggleFullscreen = useCallback(() => {
    if (!containerRef.current) return;
    if (!document.fullscreenElement) {
      containerRef.current.requestFullscreen();
    } else {
      document.exitFullscreen();
    }
  }, []);

  useEffect(() => {
    const onFsChange = () => setIsFullscreen(containerRef.current !== null && document.fullscreenElement === containerRef.current);
    document.addEventListener('fullscreenchange', onFsChange);
    return () => document.removeEventListener('fullscreenchange', onFsChange);
  }, []);

  const handleRun = useCallback(async () => {
    if (isExecuting) return;
    setIsInitializing(executor.isReady ? !executor.isReady() : false);
    setIsExecuting(true);
    await new Promise(r => setTimeout(r, 0));

    try {
      const res: ExecutionResult = await executor.execute(code);
      if (res.success) {
        setResult({ data: res.data ?? [], executionTime: res.executionTime });
      } else {
        setResult({ data: [], error: res.error, executionTime: res.executionTime });
      }
    } catch (err) {
      setResult({ data: [], error: err instanceof Error ? err.message : String(err), executionTime: 0 });
    } finally {
      setIsExecuting(false);
      setIsInitializing(false);
    }
  }, [code, executor, isExecuting]);

  handleRunRef.current = handleRun;

  useEffect(() => {
    if (!isExecuting || busyDelay <= 0) return;
    const timer = setTimeout(() => setBusyShown(true), busyDelay);
    return () => {
      clearTimeout(timer);
      setBusyShown(false);
    };
  }, [isExecuting, busyDelay]);

  const handleReset = useCallback(() => {
    setCode(initialCode);
    setResult(null);
  }, [initialCode]);

  const handleCopy = useCallback(async () => {
    await navigator.clipboard.writeText(code);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  }, [code]);

  const handleEditorDidMount: OnMount = (editor, monaco) => {
    editorRef.current = editor;
    void measureEditorFont(monaco);

    setEditorHeight(editor.getContentHeight());
    editor.onDidContentSizeChange(() => setEditorHeight(editor.getContentHeight()));

    if (!readonly) {
      editor.addAction({
        id: 'run-query',
        label: 'Run Query',
        keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter],
        run: () => {
          handleRunRef.current();
        },
      });
    }
  };

  const handleBeforeMount = (monaco: typeof import('monaco-editor')) => {
    registerRqlLanguage(monaco);
  };

  const columns = result?.data && result.data.length > 0 ? Object.keys(result.data[0]) : [];

  const showBusy = isExecuting && (busyDelay <= 0 || busyShown);
  const busyLabel = !showBusy ? undefined : isInitializing ? 'Downloading...' : 'Running...';

  const content = (
    <div ref={containerRef} className={`rdb-snippet${isFullscreen ? ' rdb-snippet--fullscreen' : ''}${className ? ` ${className}` : ''}`}>
      <div className="rdb-snippet__header">
        <div className="rdb-snippet__title">
          {title}
          {expectsError && <ExpectsError code={expectsError} className="ml-2" />}
        </div>
        <div className="rdb-snippet__actions">
          {!readonly && (
            <button
              onClick={toggleFullscreen}
              className="rdb-snippet__action-btn"
              title={isFullscreen ? 'Exit fullscreen' : 'Fullscreen'}
            >
              {isFullscreen ? (
                <>
                  <svg className="rdb-snippet__action-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                    <polyline points="4 14 10 14 10 20" />
                    <polyline points="20 10 14 10 14 4" />
                    <line x1="14" y1="10" x2="21" y2="3" />
                    <line x1="3" y1="21" x2="10" y2="14" />
                  </svg>
                  exit
                </>
              ) : (
                <>
                  <svg className="rdb-snippet__action-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                    <polyline points="15 3 21 3 21 9" />
                    <polyline points="9 21 3 21 3 15" />
                    <line x1="21" y1="3" x2="14" y2="10" />
                    <line x1="3" y1="21" x2="10" y2="14" />
                  </svg>
                  expand
                </>
              )}
            </button>
          )}
          <button
            onClick={handleCopy}
            className="rdb-snippet__action-btn"
            title="Copy code"
          >
            {copied ? (
              <>
                <svg className="rdb-snippet__action-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                  <polyline points="20 6 9 17 4 12" />
                </svg>
                copied
              </>
            ) : (
              <>
                <svg className="rdb-snippet__action-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                  <rect x="9" y="9" width="13" height="13" rx="2" ry="2" />
                  <path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
                </svg>
                copy
              </>
            )}
          </button>
          {!readonly && (
            <button
              onClick={handleReset}
              className="rdb-snippet__action-btn"
              title="Reset code"
            >
              <svg className="rdb-snippet__action-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                <polyline points="1 4 1 10 7 10" />
                <path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10" />
              </svg>
              reset
            </button>
          )}
          {!readonly && <RunButton onRun={handleRun} disabled={isExecuting} busyLabel={busyLabel} />}
        </div>
      </div>

      {description && (
        <div className="rdb-snippet__description">
          <p className="rdb-snippet__description-text">
            <span className="rdb-snippet__description-marker">// </span>{description}
          </p>
        </div>
      )}

      {readonly ? (
        <div className="rdb-snippet__editor-wrap" style={{ height: editorHeight }}>
          <Editor
            height="100%"
            language="rql"
            theme={RQL_THEME[resolved]}
            value={code}
            beforeMount={handleBeforeMount}
            onMount={handleEditorDidMount}
            options={{
              readOnly: true,
              minimap: { enabled: false },
              lineNumbers: 'on',
              glyphMargin: false,
              folding: false,
              lineDecorationsWidth: 16,
              lineNumbersMinChars: 3,
              scrollBeyondLastLine: false,
              scrollbar: { vertical: 'hidden', horizontal: 'hidden', alwaysConsumeMouseWheel: false },
              overviewRulerLanes: 0,
              hideCursorInOverviewRuler: true,
              overviewRulerBorder: false,
              renderLineHighlight: 'none',
              fontFamily: EDITOR_FONT,
              fontSize: 13,
              lineHeight: 20,
              padding: { top: 12, bottom: 12 },
              wordWrap: 'on',
              automaticLayout: true,
            }}
          />
        </div>
      ) : isFullscreen ? (
        <SplitPane
          initialSplit={50}
          top={
            <div className="rdb-snippet__editor--fullscreen">
              <Editor
                height="100%"
                language="rql"
                theme={RQL_THEME[resolved]}
                value={code}
                onChange={(value) => setCode(value || '')}
                beforeMount={handleBeforeMount}
                onMount={handleEditorDidMount}
                options={{
                  minimap: { enabled: false },
                  lineNumbers: 'on',
                  glyphMargin: false,
                  folding: false,
                  lineDecorationsWidth: 16,
                  lineNumbersMinChars: 3,
                  scrollBeyondLastLine: false,
                  scrollbar: { vertical: 'auto', horizontal: 'auto' },
                  overviewRulerLanes: 0,
                  hideCursorInOverviewRuler: true,
                  overviewRulerBorder: false,
                  renderLineHighlight: 'none',
                  fontFamily: EDITOR_FONT,
                  fontSize: 13,
                  lineHeight: 20,
                  padding: { top: 12, bottom: 12 },
                  wordWrap: 'on',
                  automaticLayout: true,
                }}
              />
            </div>
          }
          bottom={
            <div className="rdb-snippet__fullscreen-bottom">
              {result && (
                <div className={`rdb-snippet__results rdb-snippet__results--fullscreen${showBusy ? ' rdb-snippet__results--stale' : ''}`} aria-busy={showBusy}>
                  {result.error && (
                    <SnippetError message={result.error} />
                  )}

                  {!result.error && (
                    <ResultSummary rowCount={result.data.length} executionTime={result.executionTime} />
                  )}

                  {!result.error && result.data.length > 0 && (
                    <SnippetResults data={result.data} columns={columns} />
                  )}
                </div>
              )}
            </div>
          }
        />
      ) : (
        <>
          <div className="rdb-snippet__editor-wrap" style={{ height: editorHeight }}>
            <Editor
              height="100%"
              language="rql"
              theme={RQL_THEME[resolved]}
              value={code}
              onChange={(value) => setCode(value || '')}
              beforeMount={handleBeforeMount}
              onMount={handleEditorDidMount}
              options={{
                minimap: { enabled: false },
                lineNumbers: 'on',
                glyphMargin: false,
                folding: false,
                lineDecorationsWidth: 16,
                lineNumbersMinChars: 3,
                scrollBeyondLastLine: false,
                scrollbar: { vertical: 'hidden', horizontal: 'hidden', alwaysConsumeMouseWheel: false },
                overviewRulerLanes: 0,
                hideCursorInOverviewRuler: true,
                overviewRulerBorder: false,
                renderLineHighlight: 'none',
                fontFamily: EDITOR_FONT,
                fontSize: 13,
                lineHeight: 20,
                padding: { top: 12, bottom: 12 },
                wordWrap: 'on',
                automaticLayout: true,
              }}
            />
          </div>

          {result && (
            <div className={`rdb-snippet__results-panel${showBusy ? ' rdb-snippet__results--stale' : ''}`} aria-busy={showBusy}>
              <div className="rdb-snippet__results-body">
                {result.error && (
                  <SnippetError message={result.error} />
                )}

                {!result.error && (
                  <ResultSummary rowCount={result.data.length} executionTime={result.executionTime} />
                )}

                {!result.error && result.data.length > 0 && (
                  <SnippetResults data={result.data} columns={columns} />
                )}
              </div>
            </div>
          )}
        </>
      )}
    </div>
  );

  return content;
}
