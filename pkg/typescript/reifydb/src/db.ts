// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { FrameResults, ShapeNode } from '@reifydb/core'
import type { EphemeralSubscriptionConfig } from '@reifydb/client'
import type { EphemeralSubscriptionTick } from '../native'

export interface EphemeralSubscriptionInput {
  query: string
  params?: any
  options?: EphemeralSubscriptionConfig
}

export interface Db {
  adminRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  commandRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  queryRoot<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  adminAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  commandAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  queryAs<const S extends readonly ShapeNode[]>(identity: string, rql: string, params: any, shapes: S): Promise<FrameResults<S>>
  authenticate(method: string, credentials: Record<string, string>): Promise<string>

  /**
   * `query` is the bare query and `options` carries hydrate, maxRows, throttle and linger, the same as a
   * client puts on a socket. Changes are not pushed: they come back from {@link Db.tick}.
   */
  ephemeralSubscribeAs(identity: string, subscriptions: EphemeralSubscriptionInput[]): Promise<string[]>
  ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void>
  rootIdentity(): string

  /** Advances the subscription pipeline by one pass and returns what it produced. */
  tick(): EphemeralSubscriptionTick

  /** Resolves once every write that committed before the call has been staged and drained. */
  caughtUp(): Promise<EphemeralSubscriptionTick>
}

export interface TestDb extends Db {}

export interface TestFactory {
  (): TestDb
}
