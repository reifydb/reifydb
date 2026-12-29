// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

const RESULTS = 'application/vnd.reifydb.results';

export interface ChangeRows {
    ephemeralSubscriptionId: string;
    ids: number[];
}

export class ScriptedSocket {
    readyState = 1;
    readonly sent: any[] = [];
    onmessage: ((event: {data: string | ArrayBuffer}) => void) | null = null;
    onerror: ((event: unknown) => void) | null = null;
    onclose: (() => void) | null = null;
    private readonly closeListeners: (() => void)[] = [];

    addEventListener(type: string, listener: () => void): void {
        if (type === 'close') {
            this.closeListeners.push(listener);
        }
    }

    removeEventListener(): void {
    }

    send(data: string): void {
        this.sent.push(JSON.parse(data));
    }

    close(): void {
        if (this.readyState === 3) {
            return;
        }
        this.readyState = 3;
        this.onclose?.();
        this.closeListeners.forEach(listener => listener());
    }

    requests(type: string): any[] {
        return this.sent.filter(message => message.type === type);
    }

    ackEphemeralSubscribe(ephemeralSubscriptionIds: string[]): void {
        this.ackEphemeralSubscribeEntries(ephemeralSubscriptionIds.map((ephemeral_subscription_id, index) => ({index, ephemeral_subscription_id})));
    }

    ackEphemeralSubscribeEntries(subscriptions: {index: number; ephemeral_subscription_id: string}[]): void {
        const request = this.requests('EphemeralSubscriptionSubscribe').pop();
        this.receive({id: request.id, type: 'EphemeralSubscriptionSubscribed', payload: {ephemeral_subscriptions: subscriptions}});
    }

    ackEphemeralUnsubscribe(): void {
        const request = this.requests('EphemeralSubscriptionUnsubscribe').pop();
        this.receive({id: request.id, type: 'EphemeralSubscriptionUnsubscribed', payload: {ephemeral_subscription_ids: request.payload.ephemeral_subscription_ids}});
    }

    change(entries: ChangeRows[]): void {
        this.receive({
            type: 'EphemeralSubscriptionChange',
            payload: {
                entries: entries.map(({ephemeralSubscriptionId, ids}) => ({
                    ephemeral_subscription_id: ephemeralSubscriptionId,
                    content_type: RESULTS,
                    body: {results: [{op: 1, columns: [{name: 'id', type: {id: 'Int32'}, payload: ids.map(String)}]}]}
                }))
            }
        });
    }

    closed(ephemeralSubscriptionId: string): void {
        this.receive({type: 'EphemeralSubscriptionClosed', payload: {ephemeral_subscription_id: ephemeralSubscriptionId}});
    }

    changeList(entries: [ephemeralSubscriptionId: string, rbcf: Uint8Array][]): void {
        const encoder = new TextEncoder();
        const parts: number[] = [0x01, ...u32(entries.length)];
        for (const [ephemeralSubscriptionId, rbcf] of entries) {
            const id = encoder.encode(ephemeralSubscriptionId);
            parts.push(...u32(id.length), ...id, ...u32(rbcf.length), ...rbcf);
        }
        this.onmessage?.({data: new Uint8Array(parts).buffer});
    }

    ackAuth(): void {
        const request = this.requests('Auth').pop();
        this.receive({id: request.id, type: 'Auth', payload: {}});
    }

    failAuth(code: string): void {
        const request = this.requests('Auth').pop();
        this.receive({id: request.id, type: 'Err', payload: {diagnostic: {sources: [], value: {code, message: 'InvalidToken', notes: []}}}});
    }

    unsubscribed(): string[][] {
        return this.requests('EphemeralSubscriptionUnsubscribe').map(request => request.payload.ephemeral_subscription_ids);
    }

    private receive(message: unknown): void {
        this.onmessage?.({data: JSON.stringify(message)});
    }
}

function u32(n: number): number[] {
    return [n & 0xff, (n >>> 8) & 0xff, (n >>> 16) & 0xff, (n >>> 24) & 0xff];
}
