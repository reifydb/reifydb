// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export { Console, type ConsoleProps, type ConnectionConfig, type CatalogPlacement } from './components/console';
export { Snippet, type SnippetProps } from './components/snippet';

export { WasmExecutor, type WasmDB } from './executor/wasm-executor';
export { WsExecutor, type WsClient } from './executor/ws-executor';

export type { Executor, ExecutionResult, HistoryEntry, TransactionType } from './types';

export { rqlLanguageDefinition, rqlLanguageConfiguration } from './monaco/rql-language';
export { RQL_THEME, rqlThemes, type RqlTokenKind } from './monaco/themes';
export { rqlTokens, type RqlToken } from './monaco/rql-tokens';
export { registerRqlLanguage } from './monaco/register';
export type { editor } from 'monaco-editor';

export { formatValue, getValueStyle } from './format/value';
