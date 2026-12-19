// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { readDiagnostic } from '@reifydb/core';
import type { WireDiagnostic } from '@reifydb/core';
import type { Executor, ExecutionResult, Diagnostic } from '../types';

export interface WasmDB {
  admin(rql: string): Promise<unknown> | unknown;
}

export class WasmExecutor implements Executor {
  private db: WasmDB;

  constructor(db: WasmDB) {
    this.db = db;
  }

  async execute(rql: string): Promise<ExecutionResult> {
    const trimmed = rql.trim();
    const query = trimmed.endsWith(';') ? trimmed.slice(0, -1).trim() : trimmed;

    if (!query) {
      return { success: true, data: [], executionTime: 0 };
    }

    const startTime = performance.now();
    try {
      const results = await this.db.admin(query);
      const executionTime = Math.round(performance.now() - startTime);
      return {
        success: true,
        data: Array.isArray(results) ? results : [],
        executionTime,
      };
    } catch (error) {
      const executionTime = Math.round(performance.now() - startTime);
      let diagnostic: Diagnostic | undefined;
      const nested = error && typeof error === 'object' ? (error as { diagnostic?: unknown }).diagnostic : undefined;
      if (nested && typeof nested === 'object') {
        diagnostic = readDiagnostic(nested as WireDiagnostic);
      } else if (error && typeof error === 'object' && 'code' in error) {
        const e = error as Record<string, unknown>;
        diagnostic = {
          code: String(e.code),
          message: String(e.message ?? ''),
          rql: e.rql as string | undefined,
          fragment: e.fragment as Diagnostic['fragment'],
          label: e.label as string | undefined,
          help: e.help as string | undefined,
          notes: Array.isArray(e.notes) ? e.notes.map(String) : [],
          cause: e.cause as Diagnostic | undefined,
        };
      }
      return {
        success: false,
        error: error instanceof Error ? error.message : String(error),
        diagnostic,
        executionTime,
      };
    }
  }

}
