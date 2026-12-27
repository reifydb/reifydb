// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {StrictMode} from 'react';
import {render, screen, waitFor} from '@testing-library/react';
import {Shape} from '@reifydb/core';
import type {WsClient} from '@reifydb/client';
import {Store} from '@reifydb/store';
import {StoreProvider, useEphemeralSubscription} from '../../src';
import {connect, namespace, poll, readSpec} from './setup';

const ns = namespace('use_sub_it');
const items = Shape.object({id: Shape.int32(), name: Shape.utf8()});
const ephemeralSubscriptionRow = Shape.object({id: Shape.uint64()});

let counter = 0;

describe('useEphemeralSubscription against a live server', () => {
    let client: WsClient;
    let store: Store;

    async function table(prefix: string, columns = 'id: int32, name: utf8'): Promise<string> {
        counter += 1;
        const name = `${ns}::${prefix}_${counter}`;
        await client.admin(`create table ${name} { ${columns} }`, null, []);
        return name;
    }

    async function ephemeralSubscriptionCount(): Promise<number> {
        const [rows] = await client.query('from system::subscriptions', null, [ephemeralSubscriptionRow]);
        return rows.length;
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

    it('renders loading first and then ready once the server acknowledges', async () => {
        const name = await table('ready');
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <div data-testid="status">{entry.status}</div>;
        }
        render(<StoreProvider store={store}><View/></StoreProvider>);
        expect(screen.getByTestId('status').textContent).toBe('loading');
        await waitFor(() => expect(screen.getByTestId('status').textContent).toBe('ready'));
    });

    it('an insert, an update and a delete each reach the rendered output', async () => {
        const name = await table('ops');
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <ul data-testid={entry.status}>{entry.data.map(row => <li key={row.id}>{row.name}</li>)}</ul>;
        }
        render(<StoreProvider store={store}><View/></StoreProvider>);
        await screen.findByTestId('ready');

        await client.command(`insert ${name} [{ id: 1, name: 'a' }]`, null, []);
        await screen.findByText('a');

        await client.command(`update ${name} { name: 'b' } filter id == 1`, null, []);
        await screen.findByText('b');
        await waitFor(() => expect(screen.queryByText('a')).toBeNull());

        await client.command(`delete ${name} filter id == 1`, null, []);
        await waitFor(() => expect(screen.queryByText('b')).toBeNull());
    });

    it('unmounting removes the subscription from the server', async () => {
        const name = await table('unmount');
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <div data-testid={entry.status}/>;
        }
        const before = await ephemeralSubscriptionCount();
        const {unmount} = render(<StoreProvider store={store}><View/></StoreProvider>);
        await screen.findByTestId('ready');
        expect(await ephemeralSubscriptionCount()).toBe(before + 1);
        unmount();
        await poll(async () => (await ephemeralSubscriptionCount()) === before);
    });

    it('under StrictMode a mount still leaves exactly one server subscription', async () => {
        const name = await table('strict');
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <div data-testid={entry.status}/>;
        }
        const before = await ephemeralSubscriptionCount();
        const {unmount} = render(
            <StrictMode><StoreProvider store={store}><View/></StoreProvider></StrictMode>
        );
        await screen.findByTestId('ready');
        expect(await ephemeralSubscriptionCount()).toBe(before + 1);
        unmount();
        await poll(async () => (await ephemeralSubscriptionCount()) === before);
    });

    it('two components on the same query share one server subscription and both see the row', async () => {
        const name = await table('shared');
        function View({tag}: {tag: string}) {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null);
            return <div data-testid={tag}>{entry.data.map(row => row.name).join(',')}</div>;
        }
        const before = await ephemeralSubscriptionCount();
        const {unmount} = render(
            <StoreProvider store={store}><View tag="one"/><View tag="two"/></StoreProvider>
        );
        await waitFor(async () => expect(await ephemeralSubscriptionCount()).toBe(before + 1));
        await client.command(`insert ${name} [{ id: 1, name: 'shared' }]`, null, []);
        await waitFor(() => {
            expect(screen.getByTestId('one').textContent).toBe('shared');
            expect(screen.getByTestId('two').textContent).toBe('shared');
        });
        unmount();
        await poll(async () => (await ephemeralSubscriptionCount()) === before);
    });

    it('a subscription to a missing table renders the error status', async () => {
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${ns}::not_there`), null);
            return <div data-testid="status">{entry.status}</div>;
        }
        render(<StoreProvider store={store}><View/></StoreProvider>);
        await waitFor(() => expect(screen.getByTestId('status').textContent).toBe('error'));
    });

    it('enabled false never subscribes on the server', async () => {
        const name = await table('disabled');
        function View() {
            const entry = useEphemeralSubscription(readSpec(items, `from ${name}`), null, {enabled: false});
            return <div data-testid="status">{entry.status}</div>;
        }
        const before = await ephemeralSubscriptionCount();
        render(<StoreProvider store={store}><View/></StoreProvider>);
        await new Promise(resolve => setTimeout(resolve, 500));
        expect(await ephemeralSubscriptionCount()).toBe(before);
        expect(screen.getByTestId('status').textContent).toBe('loading');
    });

    it('primitive and value object shapes both decode through the hook', async () => {
        const name = await table('shapes', 'id: int32, big: int64');
        const primitive = Shape.object({id: Shape.int32(), big: Shape.int64()});
        const wrapped = Shape.object({id: Shape.int32(), big: Shape.int64Value()});
        const plainSpec = readSpec(primitive, `from ${name}`).options({config: {hydrate: 10}});
        const valueSpec = readSpec(wrapped, `from ${name}`).options({config: {hydrate: 10}});
        function View() {
            const plain = useEphemeralSubscription(plainSpec, null);
            const value = useEphemeralSubscription(valueSpec, null);
            return (
                <div>
                    <span data-testid="plain">{plain.data.map(r => typeof r.big).join(',')}</span>
                    <span data-testid="value">{value.data.map(r => r.big.type).join(',')}</span>
                </div>
            );
        }
        render(<StoreProvider store={store}><View/></StoreProvider>);
        await client.command(`insert ${name} [{ id: 1, big: 9007199254740993 }]`, null, []);
        await waitFor(() => {
            expect(screen.getByTestId('plain').textContent).toBe('bigint');
            expect(screen.getByTestId('value').textContent).toBe('Int64');
        });
    });
});
