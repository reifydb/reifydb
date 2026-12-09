// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Shape} from '@reifydb/core';
import {Store, rql} from '../src';
import {FakeClient, flush} from './fake-client';

const shape = Shape.object({id: Shape.int32(), name: Shape.utf8()});
const items = rql(shape)`from test::items`;

describe('reset', () => {
    it('reset unsubscribes every live subscription and clears all entries', async () => {
        const client = new FakeClient();
        const store = new Store(client);
        store.ephemeralSubscribe(items, null);
        store.ephemeralSubscribe(rql(shape)`from test::items filter id == 1`, null);
        await flush();
        client.subscribes[0].resolve(['sub-1', 'sub-2']);
        await flush();
        store.reset();
        expect(store.getSnapshot().entries).toEqual({});
        await flush();
        expect(client.unsubscribes.map(call => call.ephemeralSubscriptionIds)).toEqual([['sub-1', 'sub-2']]);
        store.ephemeralSubscribe(items, null);
        await flush();
        expect(client.subscribes).toHaveLength(2);
    });
});
