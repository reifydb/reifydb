// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { formatValue, valueRole } from '@reifydb/core';
import { createWasmDb, type WasmDB } from '../src/index';

type Row = Record<string, unknown>;
const TABLE = `create namespace ty;
create table ty::t { id: Int32, big: Int64, price: Decimal(18, 2), name: Utf8, ok: Bool, at: DateTime, day: Date, gone: Option(Int32) }`;
const INSERT = `insert ty::t [{ id: 1, big: 9007199254740993, price: 89.5, name: "007", ok: true, at: cast("2024-01-15T10:30:00", DateTime), day: cast("2024-01-15", Date), gone: none }]`;

describe('types of the values from the engine', () => {
  let db: WasmDB;

  beforeAll(async () => {
    db = await createWasmDb();
    db.admin(TABLE);
    db.command(INSERT);
  });
  afterAll(() => db.free());

  it.each(['query', 'admin', 'command'] as const)('%s keeps the type of every column', (method) => {
    // Without the type a page cannot tell a number from a text that looks like one.
    const [row] = db[method]('from ty::t map { id, big, price, name, ok, at, day, gone }') as Row[];
    const roles = Object.fromEntries(Object.entries(row).map(([name, value]) => [name, valueRole(value)]));
    expect(roles).toMatchObject({ id: 'number', big: 'number', price: 'number', name: 'string', ok: 'boolean', at: 'temporal', day: 'temporal', gone: 'none' });
  });

  it('keeps the exact value next to the type', () => {
    // A value that goes through a js number loses its last digits.
    const [row] = db.query('from ty::t map { big, price, name, gone }') as Row[];
    expect(Object.fromEntries(Object.entries(row).map(([name, value]) => [name, formatValue(value)]))).toMatchObject({
      big: '9007199254740993',
      price: '89.50',
      name: '007',
      gone: 'none',
    });
  });

  it('reads a list column', () => {
    // A list is the one shape that is not text, so it must not be passed through undecoded.
    const [row] = db.query('map { l: [1, 2, 3] }') as Row[];
    expect(valueRole(row.l)).not.toBe('string');
    expect(formatValue(row.l)).toContain('2');
  });
});
