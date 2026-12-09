// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {DurationValue, Shape} from '@reifydb/core';
import {WsClient} from '@reifydb/client';
import type {EphemeralSubscriptionConfig} from '@reifydb/client';
import {Store, rql} from '../src';
import {flush} from './fake-client';
import {ScriptedSocket} from './scripted-socket';

const shape = Shape.object({id: Shape.int32(), name: Shape.utf8()});
const items = rql(shape)`from test::items`;
const other = rql(shape)`from test::others`;
const tuned: EphemeralSubscriptionConfig = {hydration: {enabled: true, maxRows: 50}, throttle: DurationValue.fromMilliseconds(250), linger: DurationValue.fromMilliseconds(100)};

let sockets: ScriptedSocket[] = [];
let client: WsClient | undefined;

async function connect(): Promise<WsClient> {
    client = await WsClient.connect({url: 'ws://test', reconnectDelayMs: 0});
    return client;
}

async function dropConnection(): Promise<ScriptedSocket> {
    sockets[sockets.length - 1].close();
    await flush();
    return sockets[sockets.length - 1];
}

beforeEach(() => {
    sockets = [];
    function WebSocket(): ScriptedSocket {
        const socket = new ScriptedSocket();
        sockets.push(socket);
        return socket;
    }
    vi.stubGlobal('WebSocket', WebSocket);
    vi.stubGlobal('window', {WebSocket});
});

afterEach(async () => {
    await client?.disconnect();
    client = undefined;
    vi.unstubAllGlobals();
});

describe('reconnect', () => {
    it('replaces the rows with the snapshot the server re-hydrates after a reconnect', async () => {
        // The snapshot must replace the rows, otherwise a row deleted while offline renders forever.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        sockets[0].insert('server-1', [[1, 1, 'a'], [2, 2, 'b']]);
        await flush();

        const second = await dropConnection();
        second.ackEphemeralSubscribe(['server-2']);
        second.insert('server-2', [[1, 1, 'a']]);
        await flush();

        expect(store.getEntry(items, null).data).toEqual([{id: 1, name: 'a'}]);
    });

    it('empties an entry whose rows were all deleted while disconnected', async () => {
        // An empty snapshot sends no change at all, so the rows must be dropped when the new id is acked.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        sockets[0].insert('server-1', [[1, 1, 'a'], [2, 2, 'b']]);
        await flush();

        const second = await dropConnection();
        second.ackEphemeralSubscribe(['server-2']);
        await flush();

        expect(store.getEntry(items, null).data).toEqual([]);
    });

    it('releases through the id the server issued on reconnect, not the old one', async () => {
        // The old id is dead on the new connection, so a release through it must never happen or the live one leaks.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        await flush();

        const second = await dropConnection();
        second.ackEphemeralSubscribe(['server-2']);
        await flush();
        release();
        await flush();

        expect(second.unsubscribed()).toEqual(['server-2']);
    });

    it('replaces the rows and adopts the new id for a batched subscription after a reconnect', async () => {
        // Pages open through batches, so the batched path must replace rows and adopt ids exactly like a single one.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        sockets[0].insert('server-1', [[1, 1, 'a'], [2, 2, 'b']]);
        await flush();

        const second = await dropConnection();
        second.ackEphemeralSubscribe(['server-2']);
        second.insert('server-2', [[1, 1, 'a']]);
        await flush();

        expect(store.getEntry(items, null).data).toEqual([{id: 1, name: 'a'}]);
        release();
        await flush();
        expect(second.unsubscribed()).toEqual(['server-2']);
    });
});

describe('released batch subscriptions', () => {
    it('re-establishes only the subscriptions still held after a reconnect', async () => {
        // A released subscription must never come back on reconnect, or it streams rows nobody reads forever.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        store.ephemeralSubscribe(other.options({config: tuned}), null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1', 'server-2']);
        await flush();
        release();
        await flush();
        sockets[0].ackEphemeralUnsubscribe(['server-1']);
        await flush();

        const second = await dropConnection();

        const [first] = sockets[0].requests('EphemeralSubscriptionSubscribe');
        expect(second.requests('EphemeralSubscriptionSubscribe').map(request => request.payload.ephemeral_subscriptions)).toEqual([[first.payload.ephemeral_subscriptions[1]]]);
    });

    it('sends no batch at all once every subscription was released', async () => {
        // An emptied batch must be dropped, otherwise every reconnect re-opens subscriptions nobody holds.
        const store = new Store(await connect());
        const releaseItems = store.ephemeralSubscribe(items, null);
        const releaseOthers = store.ephemeralSubscribe(other, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1', 'server-2']);
        await flush();
        releaseItems();
        releaseOthers();
        await flush();
        sockets[0].ackEphemeralUnsubscribe(['server-1', 'server-2']);
        await flush();

        const second = await dropConnection();

        expect(second.requests('EphemeralSubscriptionSubscribe')).toEqual([]);
    });
});

describe('a second drop during resubscribe', () => {
    it('re-establishes every subscription on the next reconnect instead of losing them', async () => {
        // A drop mid-resubscribe must leave the unfinished ones for the next reconnect, or they go stale forever.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        store.ephemeralSubscribe(other, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-2']);
        sockets[0].insert('server-1', [[1, 1, 'a']]);
        sockets[0].insert('server-2', [[1, 1, 'b']]);
        await flush();

        const second = await dropConnection();
        const third = await dropConnection();

        expect(second.requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
        expect(third.requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
        third.ackEphemeralSubscribe(['server-3']);
        await flush();
        third.ackEphemeralSubscribe(['server-4']);
        third.insert('server-3', [[2, 2, 'c']]);
        third.insert('server-4', [[2, 2, 'd']]);
        await flush();

        expect(store.getEntry(items, null)).toMatchObject({status: 'ready', data: [{id: 2, name: 'c'}]});
        expect(store.getEntry(other, null)).toMatchObject({status: 'ready', data: [{id: 2, name: 'd'}]});
    });

    it('re-establishes a subscription acknowledged on the connection that dropped again', async () => {
        // An id acked on the dead connection is dead too, so it must be resubscribed rather than kept as live.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        store.ephemeralSubscribe(other, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-2']);
        await flush();

        const second = await dropConnection();
        second.ackEphemeralSubscribe(['server-3']);
        await flush();
        const third = await dropConnection();
        third.ackEphemeralSubscribe(['server-4']);
        await flush();
        third.ackEphemeralSubscribe(['server-5']);
        await flush();

        expect(third.requests('EphemeralSubscriptionSubscribe')).toHaveLength(2);
        expect(store.getEntry(items, null).status).toBe('ready');
        expect(store.getEntry(other, null).status).toBe('ready');
    });
});

describe('subscribing while offline', () => {
    it('sends a subscribe started while disconnected once the connection is back', async () => {
        // A subscribe written into the dead socket is lost, so the entry would stay loading forever.
        const store = new Store(await connect());
        sockets[0].close();
        store.ephemeralSubscribe(items, null);
        await flush();

        expect(sockets[1].requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
        sockets[1].ackEphemeralSubscribe(['server-1']);
        sockets[1].insert('server-1', [[1, 1, 'a']]);
        await flush();

        expect(store.getEntry(items, null)).toMatchObject({status: 'ready', data: [{id: 1, name: 'a'}]});
    });

    it('sends a batch started while disconnected once the connection is back', async () => {
        // Pages open through batches, so an offline batch must be held exactly like a single subscribe.
        const store = new Store(await connect());
        sockets[0].close();
        store.ephemeralSubscribe(items, null);
        await flush();

        expect(sockets[1].requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
        sockets[1].ackEphemeralSubscribe(['server-1']);
        await flush();

        expect(store.getEntry(items, null).status).toBe('ready');
    });

    it('retries a subscribe the dropped connection never acknowledged', async () => {
        // A drop before the ack must not fail the subscribe for good, or the entry errors on a routine blip.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();

        const second = await dropConnection();

        expect(second.requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
        second.ackEphemeralSubscribe(['server-1']);
        await flush();
        expect(store.getEntry(items, null).status).toBe('ready');
    });
});

describe('unsubscribing while offline', () => {
    it('resolves an unsubscribe made while disconnected instead of waiting on the dead socket', async () => {
        // The server subscription died with the connection, so waiting on the dead socket hangs the caller forever.
        const ws = await connect();
        const subscribed = ws.ephemeralSubscribe([{rql: items.rql, shape, callbacks: {}}]);
        sockets[0].ackEphemeralSubscribe(['server-1']);
        const [id] = await subscribed;

        sockets[0].close();
        let settled = false;
        ws.ephemeralUnsubscribe([id]).then(() => settled = true);
        await flush();

        expect(settled).toBe(true);
    });

    it('never re-establishes a subscription released while disconnected', async () => {
        // A release that only reaches the dead socket must still stop the reconnect from reviving the subscription.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        await flush();

        sockets[0].close();
        release();
        await flush();

        expect(sockets[1].requests('EphemeralSubscriptionSubscribe')).toEqual([]);
    });

    it('never re-establishes a batch subscription released while disconnected', async () => {
        // Pages release batch subscriptions one by one, so a subscription released offline must not come back with its batch.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        store.ephemeralSubscribe(other.options({config: tuned}), null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1', 'server-2']);
        await flush();

        sockets[0].close();
        release();
        await flush();

        const [first] = sockets[0].requests('EphemeralSubscriptionSubscribe');
        expect(sockets[1].requests('EphemeralSubscriptionSubscribe').map(request => request.payload.ephemeral_subscriptions)).toEqual([[first.payload.ephemeral_subscriptions[1]]]);
    });

    it('never re-establishes a subscription released while a second drop left it waiting', async () => {
        // A subscription waiting to be re-established is still held, so a release must cancel the wait too.
        const store = new Store(await connect());
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        await flush();

        await dropConnection();
        sockets[1].close();
        release();
        await flush();

        expect(sockets[2].requests('EphemeralSubscriptionSubscribe')).toEqual([]);
    });

    it('never sends a resubscribe for a subscription released while the resubscribe was underway', async () => {
        // EphemeralResubscribes go out one at a time, so one released before its turn must be skipped rather than revived.
        const store = new Store(await connect());
        store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        const release = store.ephemeralSubscribe(other, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-2']);
        await flush();

        const second = await dropConnection();
        release();
        await flush();
        second.ackEphemeralSubscribe(['server-3']);
        await flush();

        expect(second.requests('EphemeralSubscriptionSubscribe')).toHaveLength(1);
    });

    it('gives back the new id of a subscription released while its resubscribe was in flight', async () => {
        // The caller already let go, so the fresh id must be returned to the server, never handed to its callback.
        const ws = await connect();
        const onEphemeralResubscribe = vi.fn();
        const subscribed = ws.ephemeralSubscribe([{rql: items.rql, shape, callbacks: {onEphemeralResubscribe}}]);
        sockets[0].ackEphemeralSubscribe(['server-1']);
        const [id] = await subscribed;

        const second = await dropConnection();
        await ws.ephemeralUnsubscribe([id]);
        second.ackEphemeralSubscribe(['server-2']);
        await flush();

        expect(onEphemeralResubscribe).not.toHaveBeenCalled();
        expect(second.unsubscribed()).toEqual(['server-2']);
    });

    it('unregisters a subscription whose unsubscribe the drop cut off', async () => {
        // The drop ended the server subscription too, so the cut-off unsubscribe must neither fail nor revive it.
        const onBackgroundError = vi.fn();
        const store = new Store(await connect(), {onBackgroundError});
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        await flush();
        release();
        await flush();

        const second = await dropConnection();

        expect(second.requests('EphemeralSubscriptionSubscribe')).toEqual([]);
        expect(onBackgroundError).not.toHaveBeenCalled();
    });

    it('resolves a batch unsubscribe made while disconnected and never re-establishes the batch', async () => {
        // The batch died with the connection, so waiting on the dead socket hangs and the reconnect revives it.
        const ws = await connect();
        const subscribed = ws.ephemeralSubscribe([{rql: items.rql, shape, callbacks: {}}]);
        sockets[0].ackEphemeralSubscribe(['server-1']);
        const ephemeralSubscriptionIds = await subscribed;

        sockets[0].close();
        let settled = false;
        ws.ephemeralUnsubscribe(ephemeralSubscriptionIds).then(() => settled = true);
        await flush();

        expect(settled).toBe(true);
        expect(sockets[1].requests('EphemeralSubscriptionSubscribe')).toEqual([]);
    });

    it('never re-establishes a batch unsubscribed while a second drop left its resubscribe waiting', async () => {
        // A batch waiting to be re-established is still held, so unsubscribing it must cancel the wait too.
        const ws = await connect();
        const subscribed = ws.ephemeralSubscribe([{rql: items.rql, shape, callbacks: {}}]);
        sockets[0].ackEphemeralSubscribe(['server-1']);
        const ephemeralSubscriptionIds = await subscribed;

        await dropConnection();
        sockets[1].close();
        ws.ephemeralUnsubscribe(ephemeralSubscriptionIds).catch(error => expect.unreachable(String(error)));
        await flush();

        expect(sockets[2].requests('EphemeralSubscriptionSubscribe')).toEqual([]);
    });
});

describe('a subscription the server closed', () => {
    it('marks the entry errored with its rows kept and sends no unsubscribe when it is released', async () => {
        // The server already dropped it, so an unsubscribe for its id would reach a subscription that no longer exists.
        const onBackgroundError = vi.fn();
        const ws = await connect();
        const store = new Store(ws, {onBackgroundError});
        const release = store.ephemeralSubscribe(items, null);
        await flush();
        sockets[0].ackEphemeralSubscribe(['server-1']);
        sockets[0].insert('server-1', [[1, 1, 'a']]);
        await flush();

        sockets[0].closeEphemeralSubscription('server-1');
        await flush();

        const entry = store.getEntry(items, null);
        expect(entry.status).toBe('error');
        expect(entry.error?.message).toBe('the server closed this subscription');
        expect(entry.data).toEqual([{id: 1, name: 'a'}]);

        release();
        const unsubscribed = ws.ephemeralUnsubscribe(['server-1']);
        await flush();
        expect(sockets[0].unsubscribed()).toEqual([]);
        expect(onBackgroundError).not.toHaveBeenCalled();
        await unsubscribed;
    });
});
