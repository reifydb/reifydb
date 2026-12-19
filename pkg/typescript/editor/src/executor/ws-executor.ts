// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Executor, ExecutionResult, Diagnostic } from '../types';
import { ReifyError } from '@reifydb/core';

export type TransactionType = 'admin' | 'query' | 'command';

export interface WsClient {
  admin<const S extends readonly unknown[]>(
    rql: string,
    params: unknown,
    shapes: S
  ): Promise<unknown[][]>;
  query<const S extends readonly unknown[]>(
    rql: string,
    params: unknown,
    shapes: S
  ): Promise<unknown[][]>;
  command<const S extends readonly unknown[]>(
    rql: string,
    params: unknown,
    shapes: S
  ): Promise<unknown[][]>;
}

function toDiagnostic(error: ReifyError): Diagnostic {
  return {
    code: error.code,
    rql: error.rql,
    message: error.message.replace(/^\[.*?\]\s*/, ''),
    fragment: error.fragment,
    label: error.label,
    help: error.help,
    notes: error.notes,
    cause: error.cause,
  };
}

export class WsExecutor implements Executor {
  private client: WsClient;
  transactionType: TransactionType = 'admin';

  constructor(client: WsClient) {
    this.client = client;
  }

  async execute(rql: string): Promise<ExecutionResult> {
    const trimmed = rql.trim();
    const query = trimmed.endsWith(';') ? trimmed.slice(0, -1).trim() : trimmed;

    if (!query) {
      return { success: true, data: [], executionTime: 0 };
    }

    const startTime = performance.now();
    try {
      const frames = await this.client[this.transactionType](query, null, []);
      const executionTime = Math.round(performance.now() - startTime);
      const results = frames[0] ?? [];

      const data = results.map((row: unknown) => {
        if (row && typeof row === 'object') {
          const plainRow: Record<string, unknown> = {};
          for (const [key, value] of Object.entries(row as Record<string, unknown>)) {
            plainRow[key] = value;
          }
          return plainRow;
        }
        return row as Record<string, unknown>;
      });

      return { success: true, data, executionTime };
    } catch (error) {
      const executionTime = Math.round(performance.now() - startTime);
      if (error instanceof ReifyError) {
        return { success: false, error: error.message, diagnostic: toDiagnostic(error), executionTime };
      }
      const errorMessage = error instanceof Error ? error.message : String(error);
      return { success: false, error: errorMessage, executionTime };
    }
  }

}
