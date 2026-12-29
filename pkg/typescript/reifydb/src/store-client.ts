// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {
  BinaryKind,
  CONTENT_TYPE_RBCF,
  decodeChangeListEnvelope,
  dispatchChange,
  rbcf,
  reportEphemeralSubscriptionError,
} from '@reifydb/client'
import type { EphemeralSubscriptionTarget } from '@reifydb/client'
import type { StoreClient } from '@reifydb/store'
import type { EphemeralSubscriptionTick } from '../native'
import type { Db } from './db'

export interface BridgeClient extends StoreClient {
  /**
   * Resolves once every change produced by a write that committed before the call has been
   * delivered to its subscription callbacks. Rejects if a subscription overran its queue.
   */
  caughtUp(): Promise<void>
}

export interface StoreClientOptions {
  // Runs every statement and every subscription as this identity instead of root. The engine leaves
  // $identity unset for root, so anything reading $identity needs a real user here.
  identity?: string
}

interface Hub {
  targets: Map<string, EphemeralSubscriptionTarget>
  queue: Promise<unknown>
}

const hubs = new WeakMap<Db, Hub>()

function hubOf(db: Db): Hub {
  let hub = hubs.get(db)
  if (!hub) {
    hub = { targets: new Map(), queue: Promise.resolve() }
    hubs.set(db, hub)
  }
  return hub
}

export function storeClient(db: Db, options: StoreClientOptions = {}): BridgeClient {
  const identity = options.identity
  const hub = hubOf(db)
  const targets = hub.targets

  const deliver = (ephemeralSubscriptionId: string, bytes: Uint8Array) => {
    const target = targets.get(ephemeralSubscriptionId)
    // A change for an unknown id is normal: unsubscribe drops the target while the pass that was
    // already staged is still in flight.
    if (!target) return
    let results: any[]
    try {
      results = rbcf.decode(bytes)
    } catch (error) {
      reportEphemeralSubscriptionError(target, error)
      return
    }
    dispatchChange(target, CONTENT_TYPE_RBCF, { results })
  }

  const dispatchEnvelope = (bytes: Uint8Array) => {
    if (bytes.length > 0 && bytes[0] === BinaryKind.Change) {
      for (const entry of decodeChangeListEnvelope(bytes).entries) deliver(entry.ephemeralSubscriptionId, entry.rbcf)
      return
    }
  }

  // Synchronous so caughtUp resolves only after the callbacks have actually run.
  const dispatch = (tick: EphemeralSubscriptionTick) => {
    for (const envelope of tick.envelopes) dispatchEnvelope(envelope)
    for (const ephemeralSubscriptionId of tick.closed) {
      const target = targets.get(ephemeralSubscriptionId)
      targets.delete(ephemeralSubscriptionId)
      target?.callbacks.onClosed?.()
    }
  }

  const reachCaughtUp = async () => {
    dispatch(await db.caughtUp())
  }

  // Nothing may drain between a subscribe returning its id and that id being registered, or the
  // staged hydration is read off the queue, matched to no target and dropped for good.
  const alone = <T>(work: () => Promise<T>): Promise<T> => {
    const next = hub.queue.then(work, work)
    hub.queue = next.then(
      () => undefined,
      () => undefined,
    )
    return next
  }

  return {
    query: (rql, params, shapes) =>
      identity ? db.queryAs(identity, rql, params, shapes) : db.queryRoot(rql, params, shapes),
    command: (rql, params, shapes) =>
      identity ? db.commandAs(identity, rql, params, shapes) : db.commandRoot(rql, params, shapes),
    admin: (rql, params, shapes) =>
      identity ? db.adminAs(identity, rql, params, shapes) : db.adminRoot(rql, params, shapes),
    ephemeralSubscribe: (subscriptions) =>
      alone(async () => {
        if (subscriptions.length === 0) throw new Error('subscribe requires at least one subscription')
        const ephemeralSubscriptionIds = await db.ephemeralSubscribeAs(
          identity ?? db.rootIdentity(),
          subscriptions.map((subscription) => ({
            query: subscription.rql,
            params: subscription.params,
            options: subscription.config,
          })),
        )
        subscriptions.forEach((subscription, index) => {
          const ephemeralSubscriptionId = ephemeralSubscriptionIds[index]
          if (ephemeralSubscriptionId !== undefined) {
            targets.set(ephemeralSubscriptionId, { callbacks: subscription.callbacks, shape: subscription.shape })
          }
        })
        await reachCaughtUp()
        return ephemeralSubscriptionIds
      }),
    ephemeralUnsubscribe: async (ephemeralSubscriptionIds) => {
      for (const ephemeralSubscriptionId of ephemeralSubscriptionIds) targets.delete(ephemeralSubscriptionId)
      await db.ephemeralUnsubscribe(ephemeralSubscriptionIds)
    },
    caughtUp: () => alone(reachCaughtUp),
  }
}
