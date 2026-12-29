// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {asTypedResults} from '@reifydb/core';
import type {TypedResults, ShapeNode} from '@reifydb/core';
import type {EphemeralSubscribeItem} from '@reifydb/client';
import type {StoreClient} from '@reifydb/store';

export interface Deferred<T> {
    resolve: (value: T) => void;
    reject: (error: Error) => void;
}

export interface EphemeralSubscribeCall extends Deferred<string[]> {
    subscriptions: EphemeralSubscribeItem[];
}

export interface EphemeralUnsubscribeCall extends Deferred<void> {
    ephemeralSubscriptionIds: string[];
}

export interface RequestCall extends Deferred<unknown[][]> {
    rql: string;
    params: any;
    shapes: readonly ShapeNode[];
}

function deferred<T>(): Deferred<T> & {promise: Promise<T>} {
    let resolve!: (value: T) => void;
    let reject!: (error: Error) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return {promise, resolve, reject};
}

export function flush(): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, 0));
}

export class FakeClient implements StoreClient {
    readonly subscribes: EphemeralSubscribeCall[] = [];
    readonly unsubscribes: EphemeralUnsubscribeCall[] = [];
    readonly queries: RequestCall[] = [];
    readonly commands: RequestCall[] = [];
    readonly admins: RequestCall[] = [];

    query<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
        const {promise, ...call} = deferred<unknown[][]>();
        this.queries.push({rql, params, shapes, ...call});
        return promise.then(results => asTypedResults<S>(results));
    }

    command<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
        const {promise, ...call} = deferred<unknown[][]>();
        this.commands.push({rql, params, shapes, ...call});
        return promise.then(results => asTypedResults<S>(results));
    }

    admin<const S extends readonly ShapeNode[]>(rql: string, params: any, shapes: S): Promise<TypedResults<S>> {
        const {promise, ...call} = deferred<unknown[][]>();
        this.admins.push({rql, params, shapes, ...call});
        return promise.then(results => asTypedResults<S>(results));
    }

    ephemeralSubscribe(subscriptions: EphemeralSubscribeItem[]): Promise<string[]> {
        const {promise, ...call} = deferred<string[]>();
        this.subscribes.push({subscriptions, ...call});
        return promise;
    }

    ephemeralUnsubscribe(ephemeralSubscriptionIds: string[]): Promise<void> {
        const {promise, ...call} = deferred<void>();
        this.unsubscribes.push({ephemeralSubscriptionIds, ...call});
        return promise;
    }
}
