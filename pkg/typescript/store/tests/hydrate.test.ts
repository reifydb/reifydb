// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {DurationValue, Shape} from '@reifydb/core';
import type {EphemeralSubscriptionConfig} from '@reifydb/client';
import {Store, entryKey, rql} from '../src';
import {FakeClient, flush} from './fake-client';

const shape = Shape.object({id: Shape.int32()});
const text = 'from test::items';

function spec(config: EphemeralSubscriptionConfig) {
    return rql(shape)`from test::items`.options({config});
}

function setup() {
    const client = new FakeClient();
    return {client, store: new Store(client, {onBackgroundError: error => { throw error; }})};
}

describe('the entry key', () => {
    it('separates different row options', () => {
        // Sharing one entry would give the second reader the row count of the first.
        const keys = [undefined, {hydrate: 10}, {hydrate: 50}, {maxRows: 10}, {hydrate: 10, maxRows: 50}]
            .map(config => entryKey(text, null, shape, config));
        expect(new Set(keys).size).toBe(keys.length);
    });

    it('ignores throttle and linger', () => {
        // They change when rows arrive, never which rows, so a second subscription would be waste.
        const timed = {hydrate: 10, throttle: DurationValue.fromMilliseconds(250), linger: DurationValue.fromMilliseconds(100)};
        expect(entryKey(text, null, shape, timed)).toBe(entryKey(text, null, shape, {hydrate: 10}));
    });
});

describe('the store', () => {
    it('opens one subscription per row option and keeps their rows apart', async () => {
        const {client, store} = setup();
        const few = spec({hydrate: 1});
        const many = spec({hydrate: 2});
        store.ephemeralSubscribe(few, null);
        store.ephemeralSubscribe(many, null);
        await flush();
        const opened = client.subscribes.flatMap(call => call.subscriptions);
        expect(opened.map(item => item.config)).toEqual([{hydrate: 1}, {hydrate: 2}]);

        opened[0].callbacks.onInsert?.([{'#rownum': 1, id: 1}]);
        opened[1].callbacks.onInsert?.([{'#rownum': 1, id: 1}, {'#rownum': 2, id: 2}]);
        expect(store.getEntry(few, null).data).toEqual([{id: 1}]);
        expect(store.getEntry(many, null).data).toEqual([{id: 1}, {id: 2}]);
    });

    it('drops a row that left and shows a row that entered', async () => {
        // Without a leave handler the list grows past the limit for as long as the page is open.
        const {client, store} = setup();
        const limited = spec({hydrate: 2});
        store.ephemeralSubscribe(limited, null);
        await flush();
        const {callbacks} = client.subscribes[0].subscriptions[0];
        callbacks.onInsert?.([{'#rownum': 1, id: 1}, {'#rownum': 2, id: 2}]);
        callbacks.onLeave?.([{'#rownum': 1, id: 1}]);
        callbacks.onEnter?.([{'#rownum': 3, id: 3}]);
        expect(store.getEntry(limited, null).data).toEqual([{id: 2}, {id: 3}]);
    });

    it('ignores a leave that arrives after release', async () => {
        const {client, store} = setup();
        const release = store.ephemeralSubscribe(spec({hydrate: 1}), null);
        await flush();
        client.subscribes[0].resolve(['sub-1']);
        await flush();
        release();
        await flush();
        client.subscribes[0].subscriptions[0].callbacks.onLeave?.([{'#rownum': 1, id: 1}]);
        expect(store.getSnapshot().entries).toEqual({});
    });
});
