// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// End-to-end coverage of subscriptions over the native bridge.
//
// Every hop is real: the statement is built by the same client helper a WebSocket subscription uses,
// the change crosses the flow subsystem, the sink encodes it into the same rbcf envelope the socket
// transport puts on the wire, and the client's own decoder turns it back into callback rows. A unit
// test with a fake Db would exercise none of that, which is exactly where a bridge breaks.

import { beforeEach, describe, expect, it } from 'vitest'
import { Shape } from '@reifydb/core'
import type { EphemeralSubscriptionRow } from '@reifydb/client'
import { Reifydb } from '../src/reifydb'
import { storeClient, type BridgeClient } from '../src/store-client'
import type { Db } from '../src/db'

const rowShape = Shape.object({ id: Shape.int32(), val: Shape.int32() })

interface Seen {
  inserted: EphemeralSubscriptionRow<any>[]
  updated: EphemeralSubscriptionRow<any>[]
  removed: EphemeralSubscriptionRow<any>[]
  entered: EphemeralSubscriptionRow<any>[]
  left: EphemeralSubscriptionRow<any>[]
  errors: Error[]
}

function collector(): Seen {
  return { inserted: [], updated: [], removed: [], entered: [], left: [], errors: [] }
}

function callbacks(seen: Seen) {
  return {
    onInsert: (rows: EphemeralSubscriptionRow<any>[]) => seen.inserted.push(...rows),
    onUpdate: (rows: EphemeralSubscriptionRow<any>[]) => seen.updated.push(...rows),
    onRemove: (rows: EphemeralSubscriptionRow<any>[]) => seen.removed.push(...rows),
    onEnter: (rows: EphemeralSubscriptionRow<any>[]) => seen.entered.push(...rows),
    onLeave: (rows: EphemeralSubscriptionRow<any>[]) => seen.left.push(...rows),
    onError: (error: Error) => seen.errors.push(error),
  }
}

function build(): Db {
  return Reifydb.memory()
    .withMigrations({
      name: 'init',
      statements: [
        'create namespace app',
        'create table app::t { id: int32, val: int32 }',
        'create deferred view app::v { id: int32, val: int32 } as { from app::t map { id, val } }',
        // Root subscribes without one, but any other identity is denied by SESSION_001 until a
        // session policy grants it, which is what the identity test below depends on.
        'create session policy allow_ephemeral_subscribe { ephemeral_subscription: { filter { true } } }',
        'create table policy app_t_all on app::t { from: { filter { true } }, insert: { filter { true } } }',
        'create view policy app_v_all on app::v { from: { filter { true } } }',
      ],
    })
    .build()
}

// Created per test, not in the shared migration the single-subscription tests use.
async function secondView(db: Db): Promise<void> {
  await db.adminRoot('create table app::u { id: int32, val: int32 }', null, [])
  await db.adminRoot(
    'create deferred view app::w { id: int32, val: int32 } as { from app::u map { id, val } }',
    null,
    [],
  )
}

async function viewRowCount(client: BridgeClient): Promise<number> {
  const [rows] = await client.query('from app::v map { id, val }', null, [rowShape])
  return rows.length
}

describe('subscriptions over the native bridge', () => {
  let db: Db
  let client: BridgeClient

  beforeEach(() => {
    db = build()
    client = storeClient(db)
  })

  it('delivers a write that had to cross the flow subsystem', async () => {
    // A deferred view is what uptime subscribes to. The write has to reach the commit log producer, be
    // materialized by the flow actors and only then be staged, so this is the hop count that
    // actually matters; a table subscription would settle in one pass and prove much less.
    const seen = collector()
    await client.ephemeralSubscribe([{ rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(seen) }])
    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.caughtUp()

    expect(seen.inserted).toEqual([expect.objectContaining({ id: 1, val: 10 })])
    expect(seen.errors).toEqual([])
  })

  it('delivers rows that predate the subscription', async () => {
    // Uptime subscribes to views that already hold data. Without hydrate the page would render
    // empty until the next write happened to arrive, which is not a state the app ever recovers
    // from on its own.
    await client.command('insert app::t [{ id: 1, val: 10 }, { id: 2, val: 20 }]', null, [])

    const seen = collector()
    // No barrier here on purpose: hydrate is part of what subscribe promises.
    await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(seen), config: { hydrate: 10 } },
    ])

    expect(seen.entered.map((row) => row.id).sort()).toEqual([1, 2])
    expect(seen.inserted).toEqual([])
  })

  it('starts empty without hydrate', async () => {
    // The counterpart to the test above: it is what shows the rows there came from hydrate and
    // not from forward changes that happened to arrive late.
    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.caughtUp()
    expect(await viewRowCount(client)).toBe(1)

    const seen = collector()
    await client.ephemeralSubscribe([
      {
        rql: 'from app::v map { id, val }',
        shape: rowShape,
        callbacks: callbacks(seen),
      },
    ])

    await client.command('insert app::t [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    expect(seen.inserted.map((row) => row.id)).toEqual([2])
    expect(seen.entered).toEqual([])
    expect(seen.errors).toEqual([])
  })

  it('reports an update and a remove as their own operations', async () => {
    // The diff kind travels in the encoded frame, so a bridge that framed changes correctly but
    // dropped the op would deliver every change as an insert and the store would never remove a row.
    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])

    const seen = collector()
    await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(seen), config: { hydrate: 10 } },
    ])

    await client.command('update app::t { val: 99 } filter { id == 1 }', null, [])
    await client.caughtUp()
    expect(seen.updated).toEqual([expect.objectContaining({ id: 1, val: 99 })])

    await client.command('delete app::t filter { id == 1 }', null, [])
    await client.caughtUp()
    expect(seen.removed).toEqual([expect.objectContaining({ id: 1 })])
  })

  it('stops delivering once unsubscribed', async () => {
    // A subscription that kept delivering after unsubscribe would leak into a torn-down component,
    // and the only place that shows up is a test that keeps writing afterwards.
    const seen = collector()
    const [ephemeralSubscriptionId] = await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(seen) },
    ])
    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.caughtUp()

    await client.ephemeralUnsubscribe([ephemeralSubscriptionId])
    await client.command('insert app::t [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    expect(seen.inserted.map((row) => row.id)).toEqual([1])
  })

  it('keeps two independent subscriptions from crossing', async () => {
    // Each subscription gets its own envelope keyed by its own id, and one client holds them all in
    // one target map. A mixed-up id would hand a subscription the other one's rows, which a single
    // subscription could never catch.
    await secondView(db)

    const first = collector()
    const second = collector()
    await client.ephemeralSubscribe([{ rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(first) }])
    await client.ephemeralSubscribe([{ rql: 'from app::w map { id, val }', shape: rowShape, callbacks: callbacks(second) }])

    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.command('insert app::u [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    expect(first.inserted).toEqual([expect.objectContaining({ id: 1, val: 10 })])
    expect(second.inserted).toEqual([expect.objectContaining({ id: 2, val: 20 })])
  })

  it('routes each entry of a batch envelope to the subscription that owns it', async () => {
    // A batch change is one envelope carrying every subscription's rows keyed by subscription id, which
    // is a different frame from the single-subscription one. Two subscriptions over two views is the
    // smallest case that can tell a correct decode from one that hands a subscription the wrong entry.
    await secondView(db)

    const first = collector()
    const second = collector()
    const ephemeralSubscriptionIds = await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(first) },
      { rql: 'from app::w map { id, val }', shape: rowShape, callbacks: callbacks(second) },
    ])

    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.command('insert app::u [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    expect(first.inserted).toEqual([expect.objectContaining({ id: 1, val: 10 })])
    expect(second.inserted).toEqual([expect.objectContaining({ id: 2, val: 20 })])
    expect(first.errors).toEqual([])
    expect(second.errors).toEqual([])
    expect(ephemeralSubscriptionIds).toHaveLength(2)
  })

  it('returns the subscription ids in the order the subscriptions were given', async () => {
    // The ack reports each subscription by index, not by its place in its own list. If that index were
    // ignored the ids would still all be present and every callback would still fire, so only
    // unsubscribing one specific subscription can show the mapping is right.
    await secondView(db)

    const first = collector()
    const second = collector()
    const ephemeralSubscriptionIds = await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(first) },
      { rql: 'from app::w map { id, val }', shape: rowShape, callbacks: callbacks(second) },
    ])

    await client.ephemeralUnsubscribe([ephemeralSubscriptionIds[0]])

    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.command('insert app::u [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    expect(first.inserted).toEqual([])
    expect(second.inserted).toEqual([expect.objectContaining({ id: 2, val: 20 })])
  })

  it('hydrates every subscription of a batch from rows that predate it', async () => {
    // A multi-item call hydrates every item at one snapshot; an item skipped or mixed with another loses its rows.
    await secondView(db)
    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.command('insert app::u [{ id: 2, val: 20 }]', null, [])
    await client.caughtUp()

    const first = collector()
    const second = collector()
    await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(first), config: { hydrate: 10 } },
      { rql: 'from app::w map { id, val }', shape: rowShape, callbacks: callbacks(second), config: { hydrate: 10 } },
    ])

    expect(first.entered).toEqual([expect.objectContaining({ id: 1, val: 10 })])
    expect(second.entered).toEqual([expect.objectContaining({ id: 2, val: 20 })])
    expect(first.inserted).toEqual([])
    expect(second.inserted).toEqual([])
  })

  it('stops delivering to every subscription once the batch is unsubscribed', async () => {
    // EphemeralUnsubscribing the batch has to reach all of its subscriptions. Dropping the batch while leaving a
    // subscription registered would keep delivering rows to a caller that asked to be done.
    await secondView(db)

    const first = collector()
    const second = collector()
    const ephemeralSubscriptionIds = await client.ephemeralSubscribe([
      { rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(first) },
      { rql: 'from app::w map { id, val }', shape: rowShape, callbacks: callbacks(second) },
    ])

    await client.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await client.caughtUp()
    await client.ephemeralUnsubscribe(ephemeralSubscriptionIds)

    await client.command('insert app::t [{ id: 3, val: 30 }]', null, [])
    await client.command('insert app::u [{ id: 4, val: 40 }]', null, [])
    await client.caughtUp()

    expect(first.inserted.map((row) => row.id)).toEqual([1])
    expect(second.inserted).toEqual([])
  })

  it('refuses a batch with no subscriptions', async () => {
    await expect(client.ephemeralSubscribe([])).rejects.toThrow(/at least one subscription/)
  })

  it('runs a subscription as the configured identity', async () => {
    // The engine leaves $identity unset for root, so anything reading it needs a real user. A client
    // built with an identity has to carry it into subscribe as well as into query and command,
    // otherwise a subscription silently runs with more access than the session it belongs to.
    await db.adminRoot('create user alice', null, [])
    const [[user]] = await db.queryRoot(
      'from system::identities filter { name == $name } map { id }',
      { name: 'alice' },
      [Shape.object({ id: Shape.identityid() })],
    )
    const asAlice = storeClient(db, { identity: user.id })

    const seen = collector()
    await asAlice.ephemeralSubscribe([{ rql: 'from app::v map { id, val }', shape: rowShape, callbacks: callbacks(seen) }])
    await asAlice.command('insert app::t [{ id: 1, val: 10 }]', null, [])
    await asAlice.caughtUp()

    expect(seen.inserted).toEqual([expect.objectContaining({ id: 1, val: 10 })])
  })
})
