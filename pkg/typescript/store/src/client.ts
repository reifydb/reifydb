// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import type {FrameResults, ShapeNode} from '@reifydb/core';
import type {EphemeralSubscribeItem} from '@reifydb/client';

export interface StoreClient {

    query<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>;

    command<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>;

    admin<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<FrameResults<S>>;

    ephemeralSubscribe(subscriptions: EphemeralSubscribeItem[]): Promise<string[]>;

    ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void>;
}
