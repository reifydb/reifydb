// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {ReifyError} from '@reifydb/core';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {HttpClient} from '../src/http';
import {JsonHttpClient} from '../src/json-http';
import {WsClient} from '../src/ws';
import {JsonWsClient} from '../src/json-ws';
import {rbcf} from '../src/rbcf';
import {CONTENT_TYPE_JSON, CONTENT_TYPE_RBCF, CONTENT_TYPE_RESULTS} from '../src/content-types';
import type {ResponseMeta} from '../src/types';
import {ScriptedSocket} from './helpers/scripted-socket';

type Meta = Record<string, unknown>;
type Format = 'results' | 'rbcf' | 'json';

const GOOD: Meta = {
    fingerprint: '0x01',
    duration: '1ms',
    commit_version: '12',
    written_version: '11',
    durable_version: '10',
};

const UNREADABLE = [
    {name: 'written_version', text: undefined, shown: 'missing'},
    {name: 'durable_version', text: undefined, shown: 'missing'},
    {name: 'commit_version', text: 'abc', shown: '"abc"'},
    {name: 'written_version', text: 'abc', shown: '"abc"'},
    {name: 'durable_version', text: 'abc', shown: '"abc"'},
    {name: 'durable_version', text: '', shown: '""'},
    {name: 'durable_version', text: '-1', shown: '"-1"'},
    {name: 'durable_version', text: '0x10', shown: '"0x10"'},
] as const;

function changed(name: string, text: unknown): Meta {
    // Only the named field may differ from a good reply, otherwise another field could cause the error.
    const meta = {...GOOD, [name]: text};
    if (text === undefined) delete meta[name];
    return meta;
}

let sockets: ScriptedSocket[] = [];

function httpReply(meta: Meta, format: Format): unknown {
    const contentType = {results: CONTENT_TYPE_RESULTS, rbcf: CONTENT_TYPE_RBCF, json: CONTENT_TYPE_JSON}[format];
    const headers = new Headers({'content-type': contentType});
    for (const [key, value] of Object.entries(meta)) {
        headers.set(`x-${key.replace('_', '-')}`, String(value));
    }
    const bytes = rbcf.encode([]);
    return {
        ok: true,
        status: 200,
        headers,
        arrayBuffer: () => Promise.resolve(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)),
        text: () => Promise.resolve(format === 'results' ? '{"results":[]}' : '[]'),
    };
}

function u32(n: number): number[] {
    return [n & 0xff, (n >>> 8) & 0xff, (n >>> 16) & 0xff, (n >>> 24) & 0xff];
}

async function wsReply(meta: Meta | undefined, format: Format): Promise<void> {
    // The reply must echo the pending request id, otherwise the client drops it and the call only times out.
    await new Promise(resolve => setTimeout(resolve, 0));
    const socket = sockets[sockets.length - 1];
    const {id} = socket.requests('Command').pop();
    if (format === 'rbcf') {
        const encoder = new TextEncoder();
        const idBytes = encoder.encode(id);
        const metaBytes = encoder.encode(meta === undefined ? '' : JSON.stringify(meta));
        const parts = [0x00, ...u32(idBytes.length), ...idBytes, ...u32(metaBytes.length), ...metaBytes, ...rbcf.encode([])];
        socket.onmessage?.({data: new Uint8Array(parts).buffer});
        return;
    }
    const payload = format === 'results'
        ? {content_type: CONTENT_TYPE_RESULTS, body: {results: []}, meta}
        : {content_type: CONTENT_TYPE_JSON, body: [], meta};
    socket.onmessage?.({data: JSON.stringify({id, type: 'Command', payload})});
}

interface Transport {
    label: string;
    code: string;
    command(meta: Meta | undefined): Promise<ResponseMeta | undefined>;
}

function http(format: 'results' | 'rbcf'): Transport {
    return {
        label: `HttpClient [${format}]`,
        code: 'DECODE',
        command: async meta => {
            vi.stubGlobal('fetch', vi.fn().mockResolvedValue(httpReply(meta ?? {}, format)));
            const client = HttpClient.connect({url: 'http://test', timeoutMs: 1000, token: 't', format});
            return (await client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, [])).meta;
        },
    };
}

function ws(format: 'results' | 'rbcf', code: string): Transport {
    return {
        label: `WsClient [${format}]`,
        code,
        command: async meta => {
            const client = await WsClient.connect({url: 'ws://test', timeoutMs: 1000, format});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            const [reply] = await Promise.all([pending, wsReply(meta, format)]);
            return reply.meta;
        },
    };
}

const TRANSPORTS: Transport[] = [
    http('results'),
    http('rbcf'),
    {
        label: 'JsonHttpClient',
        code: 'DECODE',
        command: async meta => {
            vi.stubGlobal('fetch', vi.fn().mockResolvedValue(httpReply(meta ?? {}, 'json')));
            const client = JsonHttpClient.connect({url: 'http://test', timeoutMs: 1000, token: 't'});
            return (await client.commandWithMeta('INSERT t::t [{ id: 1 }]')).meta;
        },
    },
    ws('results', 'DECODE'),
    ws('rbcf', 'RBCF_DECODE'),
    {
        label: 'JsonWsClient',
        code: 'DECODE',
        command: async meta => {
            const client = await JsonWsClient.connect({url: 'ws://test', timeoutMs: 1000});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]');
            const [reply] = await Promise.all([pending, wsReply(meta, 'json')]);
            return reply.meta;
        },
    },
];

describe.each(TRANSPORTS)('unreadable response meta: $label', ({code, command}) => {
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

    afterEach(() => {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
    });

    it.each(UNREADABLE)('rejects the call when $name is $shown', async ({name, text, shown}) => {
        // A hang would surface as a timeout error with no code, so the code proves the reply itself was refused.
        const error = await command(changed(name, text)).then(
            meta => { throw new Error(`the call must reject, got ${meta?.durable_version}`); },
            (reason: unknown) => reason,
        );
        expect(error).toBeInstanceOf(ReifyError);
        expect((error as ReifyError).code).toBe(code);
        expect((error as ReifyError).message).toContain('the reply could not be read');
        expect((error as ReifyError).message).toContain(name);
        expect((error as ReifyError).message).toContain(shown);
    });

    it.each(['commit_version', 'written_version', 'durable_version'])('rejects the call when %s is above the largest version', async name => {
        // Without an upper bound the client would hand out a version that no server can ever hold.
        const error = await command(changed(name, '18446744073709551616')).then(
            () => { throw new Error(`the call must reject when ${name} is too large`); },
            (reason: unknown) => reason,
        );
        expect(error).toBeInstanceOf(ReifyError);
        expect((error as ReifyError).code).toBe(code);
        expect((error as ReifyError).message).toContain(`the reply could not be read: ${name} is not a version, got "18446744073709551616"`);
    });

    it('accepts the largest version in every version field', async () => {
        // The bound must include the largest value itself, otherwise a valid reply fails the call.
        const largest = '18446744073709551615';
        const meta = await command({...GOOD, commit_version: largest, written_version: largest, durable_version: largest});
        expect(meta).toStrictEqual({
            fingerprint: '0x01',
            duration: '1ms',
            commit_version: 18446744073709551615n,
            written_version: 18446744073709551615n,
            durable_version: 18446744073709551615n,
        });
    });

    it('accepts a reply that only lacks its commit version', async () => {
        // A query commits nothing, so only this version may be absent without failing the call.
        const meta = await command(changed('commit_version', undefined));
        expect(meta).toStrictEqual({fingerprint: '0x01', duration: '1ms', written_version: 11n, durable_version: 10n});
    });

    it('gives no meta and no error when the reply carries none', async () => {
        // Meta is optional as a whole, so a reply without it must still deliver its rows.
        expect(await command(undefined)).toBeUndefined();
    });
});
