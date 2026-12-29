// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

const RESULTS = 'application/vnd.reifydb.results';

export type Row = [rownum: number, id: number, name: string];

export class ScriptedSocket {
    readyState = 1;
    readonly sent: any[] = [];
    onmessage: ((event: {data: string}) => void) | null = null;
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

    ackEphemeralSubscribe(ephemeralSubscriptionIds: (string | null)[]): void {
        const request = this.requests('EphemeralSubscriptionSubscribe').pop();
        const subscriptions = ephemeralSubscriptionIds
            .map((ephemeral_subscription_id, index) => ({index, ephemeral_subscription_id}))
            .filter(subscription => subscription.ephemeral_subscription_id !== null);
        this.receive({id: request.id, type: 'EphemeralSubscriptionSubscribed', payload: {ephemeral_subscriptions: subscriptions}});
    }

    ackEphemeralUnsubscribe(ephemeralSubscriptionIds: string[]): void {
        const request = this.requests('EphemeralSubscriptionUnsubscribe').find(sent => sent.payload.ephemeral_subscription_ids.includes(ephemeralSubscriptionIds[0]));
        this.receive({id: request.id, type: 'EphemeralSubscriptionUnsubscribed', payload: {ephemeral_subscription_ids: ephemeralSubscriptionIds}});
    }

    refuse(type: string, code: string): void {
        const request = this.requests(type).pop();
        this.receive({id: request.id, type: 'Err', payload: {diagnostic: {sources: [], value: {code, message: code, notes: []}}}});
    }

    insert(ephemeralSubscriptionId: string, rows: Row[]): void {
        const result = {
            op: 1,
            columns: [
                {name: '#rownum', type: {id: 'Uint64'}, payload: rows.map(([rownum]) => String(rownum))},
                {name: 'id', type: {id: 'Int32'}, payload: rows.map(([, id]) => String(id))},
                {name: 'name', type: {id: 'Utf8'}, payload: rows.map(([, , name]) => name)},
            ],
        };
        this.receive({
            type: 'EphemeralSubscriptionChange',
            payload: {entries: [{ephemeral_subscription_id: ephemeralSubscriptionId, content_type: RESULTS, body: {results: [result]}}]}
        });
    }

    closeEphemeralSubscription(ephemeralSubscriptionId: string): void {
        this.receive({type: 'EphemeralSubscriptionClosed', payload: {ephemeral_subscription_id: ephemeralSubscriptionId}});
    }

    unsubscribed(): string[] {
        return this.requests('EphemeralSubscriptionUnsubscribe').flatMap(request => request.payload.ephemeral_subscription_ids);
    }

    private receive(message: unknown): void {
        this.onmessage?.({data: JSON.stringify(message)});
    }
}
