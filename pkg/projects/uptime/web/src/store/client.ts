// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {
  Client,
  ReifyError,
  Store,
  type StoreClient,
  type StoreOptions,
  type EphemeralSubscriptionCallbacks,
  type WsClient,
} from '@reifydb/react'
import { UPTIME_CONFIG } from '@/config'

export const STORE_OPTIONS: StoreOptions = {
  onBackgroundError: (err) => console.error('uptime store background error', err),
}

const AUTH_ERROR_CODES = new Set(['AUTH_FAILED', 'AUTH_REQUIRED'])

const CONNECTION_FAILURES = ['WebSocket connection failed', 'WebSocket connection timeout']

const RECONNECT_DELAY_MS = 1000

const MAX_RECONNECT_DELAY_MS = 30_000

let client: WsClient | null = null
let store: Store | null = null
let currentToken: string | null = null
let generation = 0

export function isAuthError(err: unknown): boolean {
  return err instanceof ReifyError && AUTH_ERROR_CODES.has(err.code)
}

function watchAuth(c: WsClient, onAuthError: () => void): StoreClient {
  const watch = <T>(pending: Promise<T>): Promise<T> =>
    pending.catch((err: unknown) => {
      if (isAuthError(err)) onAuthError()
      throw err
    })
  const watchErrors = <T>(callbacks: EphemeralSubscriptionCallbacks<T>): EphemeralSubscriptionCallbacks<T> => ({
    ...callbacks,
    onError: (err) => {
      if (isAuthError(err)) onAuthError()
      callbacks.onError?.(err)
    },
  })
  return {
    query: (rql, params, shapes) => watch(c.query(rql, params, shapes)),
    command: (rql, params, shapes) => watch(c.command(rql, params, shapes)),
    admin: (rql, params, shapes) => watch(c.admin(rql, params, shapes)),
    ephemeralSubscribe: (subscriptions) =>
      watch(c.ephemeralSubscribe(subscriptions.map((subscription) => ({ ...subscription, callbacks: watchErrors(subscription.callbacks) })))),
    ephemeralUnsubscribe: (ephemeralSubscriptionIds) => watch(c.ephemeralUnsubscribe(ephemeralSubscriptionIds)),
  }
}

function isConnectionFailure(err: unknown): boolean {
  return err instanceof Error && CONNECTION_FAILURES.some((failure) => err.message.startsWith(failure))
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function openSocket(token: string, gen: number, onAuthError: () => void): Promise<WsClient | undefined> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await Client.connectWs(UPTIME_CONFIG.wsUrl(), {
        token,
        format: 'rbcf',
        maxReconnectAttempts: Number.MAX_SAFE_INTEGER,
        reconnectDelayMs: RECONNECT_DELAY_MS,
        onAuthFailed: () => onAuthError(),
      })
    } catch (err) {
      if (isAuthError(err)) {
        onAuthError()
        return undefined
      }
      if (!isConnectionFailure(err)) throw err
    }
    await sleep(Math.min(RECONNECT_DELAY_MS * 2 ** attempt, MAX_RECONNECT_DELAY_MS))
    if (gen !== generation) return undefined
  }
}

export async function connect(token: string, onAuthError: () => void): Promise<Store | undefined> {
  if (client != null && store != null && currentToken === token) return store
  const gen = ++generation
  await teardown()
  if (gen !== generation) return undefined
  currentToken = token
  let authFailed = false
  const endSession = () => {
    if (gen !== generation || authFailed) return
    authFailed = true
    onAuthError()
  }
  const c = await openSocket(token, gen, endSession)
  if (c == null) return undefined
  if (gen !== generation) {
    void c.disconnect()
    return undefined
  }
  client = c
  const connected: Store = new Store(watchAuth(c, endSession), STORE_OPTIONS)
  store = connected
  return connected
}

async function teardown(): Promise<void> {
  const c = client
  client = null
  store = null
  currentToken = null
  if (c != null) {
    try {
      await c.disconnect()
    } catch (err) {
      console.error('uptime realtime disconnect failed', err)
    }
  }
}

export async function disconnect(): Promise<void> {
  generation++
  await teardown()
}
