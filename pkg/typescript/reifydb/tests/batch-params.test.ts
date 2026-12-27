// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from 'vitest'
import { Shape } from '@reifydb/core'
import type { EphemeralSubscriptionRow } from '@reifydb/client'
import { Reifydb } from '../src/reifydb'
import { storeClient } from '../src/store-client'

const rowShape = Shape.object({ id: Shape.int32(), owner: Shape.utf8() })
const rql = 'from app::v filter { owner == $owner } map { id, owner }'

interface Seen {
  inserted: EphemeralSubscriptionRow<any>[]
  entered: EphemeralSubscriptionRow<any>[]
}

function build() {
  return Reifydb.memory()
    .withMigrations({
      name: 'init',
      statements: [
        'create namespace app',
        'create table app::t { id: int32, owner: utf8 }',
        'create deferred view app::v { id: int32, owner: utf8 } as { from app::t map { id, owner } }',
      ],
    })
    .build()
}

describe('batch subscription params over the native bridge', () => {
  it('filters each subscription with its own params, on hydrate and on later changes', async () => {
    // Each subscription must bind its own params, otherwise every subscription of a per-monitor batch sees every monitor's rows.
    const client = storeClient(build())
    await client.command(`insert app::t [{ id: 1, owner: 'a' }]`, null, [])
    await client.caughtUp()

    const first: Seen = { inserted: [], entered: [] }
    const second: Seen = { inserted: [], entered: [] }
    await client.ephemeralSubscribe([
      {
        rql,
        params: { owner: 'a' },
        shape: rowShape,
        callbacks: { onInsert: (rows) => first.inserted.push(...rows), onEnter: (rows) => first.entered.push(...rows) },
        config: { hydrate: 10 },
      },
      {
        rql,
        params: { owner: 'b' },
        shape: rowShape,
        callbacks: { onInsert: (rows) => second.inserted.push(...rows), onEnter: (rows) => second.entered.push(...rows) },
        config: { hydrate: 10 },
      },
    ])
    await client.command(`insert app::t [{ id: 2, owner: 'b' }]`, null, [])
    await client.caughtUp()

    expect(first.entered).toEqual([expect.objectContaining({ id: 1, owner: 'a' })])
    expect(first.inserted).toEqual([])
    expect(second.entered).toEqual([])
    expect(second.inserted).toEqual([expect.objectContaining({ id: 2, owner: 'b' })])
  })
})
