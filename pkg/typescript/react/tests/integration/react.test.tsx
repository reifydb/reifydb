// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {render, screen, waitFor} from '@testing-library/react';
import {Shape} from '@reifydb/core';
import type {WsClient} from '@reifydb/client';
import {Store} from '@reifydb/store';
import {StoreProvider, useEphemeralSubscription} from '../../src';
import {connect, namespace, poll, readSpec, writeSpec} from './setup';

const ns = namespace('react_it');
const items = Shape.object({id: Shape.int32(), name: Shape.utf8()});
const ephemeralSubscriptionRow = Shape.object({id: Shape.uint64()});

let counter = 0;

async function ephemeralSubscriptionCount(client: WsClient): Promise<number> {
    const [rows] = await client.query('from system::subscriptions', null, [ephemeralSubscriptionRow]);
    return rows.length;
}

describe('react against a live server', () => {
    let client: WsClient;
    let store: Store;

    async function table(prefix: string): Promise<string> {
        counter += 1;
        const name = `${ns}::${prefix}_${counter}`;
        await client.admin(`create table ${name} { id: int32, name: utf8 }`, null, []);
        return name;
    }

    beforeAll(async () => {
        client = await connect();
        await client.admin(`create namespace ${ns}`, null, []);
        store = new Store(client);
    });

    afterAll(async () => {
        store.reset();
        await client.disconnect();
    });

    it('a component subscribes, a command inserts and updates, and unmount removes the server subscription', async () => {
        const name = await table('items');
        function Items() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <ul data-testid={entry.status}>{entry.data.map(row => <li key={row.id}>{row.name}</li>)}</ul>;
        }
        const before = await ephemeralSubscriptionCount(client);
        const {unmount} = render(<StoreProvider store={store}><Items/></StoreProvider>);
        await screen.findByTestId('ready');
        expect(await ephemeralSubscriptionCount(client)).toBe(before + 1);

        await store.command(writeSpec([], `insert ${name} [{ id: 1, name: 'a' }]`), null);
        await screen.findByText('a');

        await store.command(writeSpec([], `update ${name} { name: 'b' } filter id == 1`), null);
        await screen.findByText('b');
        await waitFor(() => expect(screen.queryByText('a')).toBeNull());

        unmount();
        await poll(async () => (await ephemeralSubscriptionCount(client)) === before);
    });
});
