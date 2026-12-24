// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { decode, typeFromWire, type Type, type TypeValuePair, type WireType } from '@reifydb/core';
import type { WasmDB as RawWasmDB } from '../wasm/reifydb_webassembly';
import { wasmBytes } from './load';

export { decode } from '@reifydb/core';
export type { TypeValuePair, Value } from '@reifydb/core';

export interface LoginResult {
  token: string;
  identity: string;
}

function isWireType(type: Type | WireType): type is WireType {
  return typeof type === 'object' && 'id' in type;
}

/**
 * Recursively transforms raw WASM output into decoded Value instances.
 *
 * The WASM engine returns typed values as `{type, value}` pairs.
 * This function walks the result tree and decodes each pair using `@reifydb/core`'s `decode()`.
 */
export function transformToValueInstances(result: unknown): unknown {
  if (result === null || result === undefined) return result;
  if (typeof result !== 'object') return result;
  if (Array.isArray(result)) {
    return result.map(transformToValueInstances);
  }
  const obj = result as Record<string, unknown>;
  if ('type' in obj && 'value' in obj && Object.keys(obj).length === 2) {
    const { type, value } = obj as { type: Type | WireType; value: TypeValuePair['value'] };
    return decode({ type: isWireType(type) ? typeFromWire(type) : type, value });
  }
  const transformed: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(obj)) {
    transformed[key] = transformToValueInstances(value);
  }
  return transformed;
}

/**
 * High-level wrapper around the raw WASM database engine.
 *
 * Provides typed methods for admin, command, and query operations,
 * automatically decoding WASM type-value pairs into Value instances.
 */
export class WasmDB {
  private db: RawWasmDB;

  constructor(db: RawWasmDB) {
    this.db = db;
  }

  admin(rql: string): unknown {
    return transformToValueInstances(this.db.admin(rql));
  }

  adminWithParams(rql: string, params: unknown): unknown {
    return transformToValueInstances(this.db.adminWithParams(rql, params));
  }

  command(rql: string): unknown {
    return transformToValueInstances(this.db.command(rql));
  }

  commandWithParams(rql: string, params: unknown): unknown {
    return transformToValueInstances(this.db.commandWithParams(rql, params));
  }

  query(rql: string): unknown {
    return transformToValueInstances(this.db.query(rql));
  }

  queryWithParams(rql: string, params: unknown): unknown {
    return transformToValueInstances(this.db.queryWithParams(rql, params));
  }

  loginWithPassword(identifier: string, password: string): LoginResult {
    const raw = this.db.loginWithPassword(identifier, password);
    const result = { token: raw.token, identity: raw.identity };
    raw.free();
    return result;
  }

  loginWithToken(token: string): LoginResult {
    const raw = this.db.loginWithToken(token);
    const result = { token: raw.token, identity: raw.identity };
    raw.free();
    return result;
  }

  logout(): void {
    this.db.logout();
  }

  async awaitAllFlows({ timeoutMs = 2000 }: { timeoutMs?: number } = {}): Promise<void> {
    const target = this.db.currentVersion();
    const deadline = Date.now() + timeoutMs;
    while (!this.db.flowsCaughtUpStep(target)) {
      if (Date.now() >= deadline) {
        throw new Error(`deferred flows not caught up to version ${target} within ${timeoutMs}ms`);
      }
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
  }

  advanceClock(millis: number): void {
    this.db.advanceClock(millis);
  }

  free(): void {
    this.db.free();
  }
}

/**
 * Creates a new WasmDB instance by dynamically importing the WASM module.
 *
 * The dynamic import ensures the WASM glue code is not bundled by tsup
 * and is instead resolved by the consumer's bundler (Vite, webpack, etc.).
 *
 * @example
 * ```typescript
 * import { createWasmDb } from '@reifydb/wasm';
 *
 * const db = await createWasmDb();
 * db.admin('CREATE NAMESPACE demo');
 * const results = db.query('FROM demo.users');
 * db.free();
 * ```
 */
export async function createWasmDb(): Promise<WasmDB> {
  const mod = await loadModule();
  return new WasmDB(new mod.WasmDB());
}

export interface TestingOptions {
  seed: number | bigint;
}

export async function createTestingWasmDb(options: TestingOptions): Promise<WasmDB> {
  const mod = await loadModule();
  return new WasmDB(mod.WasmDB.testing(options));
}

async function loadModule() {
  const mod = await import('../wasm/reifydb_webassembly.js');
  await mod.default({ module_or_path: await wasmBytes() });
  return mod;
}
