// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest'
import { Int32Value, ListValue, RecordValue, Shape, Utf8Value } from '@reifydb/core'
import { Reifydb } from '../src/reifydb'
import { storeClient } from '../src/store-client'

const orderShape = Shape.object({ id: Shape.int32(), customer_id: Shape.int32() })
const lineShape = Shape.object({ order_id: Shape.int32(), sku: Shape.utf8(), qty: Shape.int32() })

function build() {
  return Reifydb.memory()
    .withMigrations({
      name: 'init',
      statements: [
        'create namespace shop',
        'create table shop::orders { id: int32, customer_id: int32 }',
        'create table shop::order_lines { order_id: int32, sku: utf8, qty: int32 }',
      ],
    })
    .build()
}

function line(sku: string, qty: number): RecordValue {
  return new RecordValue({ order_id: new Int32Value(1), sku: new Utf8Value(sku), qty: new Int32Value(qty) })
}

describe('insert returning over the native bridge', () => {
  it('returns the inserted rows instead of the count result set', async () => {
    // Without returned rows an output insert cannot hand the created row back to the caller.
    const client = storeClient(build())
    const [orders] = await client.command(
      'insert shop::orders [{ id: 1, customer_id: 7 }] returning { id, customer_id }',
      null,
      [orderShape],
    )
    expect(orders).toEqual([{ '#rownum': 1, id: 1, customer_id: 7 }])
  })

  it('returns one row per record of a list parameter', async () => {
    // A list insert that drops returning would leave a multi-row output write with no rows to return.
    const client = storeClient(build())
    const [lines] = await client.command(
      'insert shop::order_lines $lines returning { order_id, sku, qty }',
      { lines: new ListValue([line('apple', 2), line('pear', 5)]) },
      [lineShape],
    )
    expect(lines).toEqual([
      { '#rownum': 1, order_id: 1, sku: 'apple', qty: 2 },
      { '#rownum': 2, order_id: 1, sku: 'pear', qty: 5 },
    ])
  })
})
