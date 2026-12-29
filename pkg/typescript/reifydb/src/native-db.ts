// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { encodeParams, columnsToRows, transformResults, checkResults, resultsFromWire } from '@reifydb/core'
import type { TypedResults, ShapeNode } from '@reifydb/core'
import { encodeEphemeralSubscribeOptions } from '@reifydb/client'
import type { ResultSet, ReifydbNode, EphemeralSubscriptionTick } from '../native'
import type { Db, EphemeralSubscriptionInput } from './db'

export class NativeDb implements Db {
  constructor(private readonly node: ReifydbNode) {}

  adminRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.adminRoot(rql, toWireParams(params)), shapes)
  }

  commandRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.commandRoot(rql, toWireParams(params)), shapes)
  }

  queryRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.queryRoot(rql, toWireParams(params)), shapes)
  }

  adminAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.adminAs(identity, rql, toWireParams(params)), shapes)
  }

  commandAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.commandAs(identity, rql, toWireParams(params)), shapes)
  }

  queryAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
    return this.execute(this.node.queryAs(identity, rql, toWireParams(params)), shapes)
  }

  authenticate(method: string, credentials: Record<string, string>): Promise<string> {
    return this.node.authenticate(method, credentials)
  }

  ephemeralSubscribeAs(identity: string, subscriptions: EphemeralSubscriptionInput[]): Promise<string[]> {
    return this.node.ephemeralSubscribeAs(identity, subscriptions.map(toNativeEphemeralSubscription))
  }

  ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void> {
    return this.node.ephemeralUnsubscribe(ephemeralSubscriptionIds)
  }

  rootIdentity(): string {
    return this.node.rootIdentity()
  }

  tick(): EphemeralSubscriptionTick {
    return this.node.tick()
  }

  async caughtUp(): Promise<EphemeralSubscriptionTick> {
    return this.node.caughtUp()
  }

  private async execute<const S extends readonly ShapeNode[]>(pending: Promise<ResultSet[]>, shapes: S): Promise<TypedResults<S>> {
    // The native binding renders result sets the same way the server does, so the column types arrive in the
    // wire's rendering and have to be read into the client's own before anything decodes them.
    const results = resultsFromWire(await pending)
    checkResults(results, shapes)
    const rows = results.map((result) => columnsToRows(result.columns, result.rowNumbers))
    return transformResults(rows, shapes)
  }
}

function toWireParams(params: any) {
  return params !== undefined && params !== null ? encodeParams(params) : undefined
}

function toNativeEphemeralSubscription(subscription: EphemeralSubscriptionInput) {
  return {
    query: subscription.query,
    params: toWireParams(subscription.params),
    options: encodeEphemeralSubscribeOptions(subscription.options),
  }
}
