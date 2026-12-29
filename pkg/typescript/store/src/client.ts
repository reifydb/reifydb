// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import type {TypedResults, ShapeNode} from '@reifydb/core';
import type {EphemeralSubscribeItem} from '@reifydb/client';

export interface StoreClient {

    query<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>>;

    command<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>>;

    admin<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>>;

    ephemeralSubscribe(subscriptions: EphemeralSubscribeItem[]): Promise<string[]>;

    ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void>;
}
