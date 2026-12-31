// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {HttpClient} from '../src/http';
import {JsonHttpClient} from '../src/json-http';
import {WsClient} from '../src/ws';
import {JsonWsClient} from '../src/json-ws';
import {rbcf} from '../src/rbcf';
import {CONTENT_TYPE_JSON, CONTENT_TYPE_RBCF, CONTENT_TYPE_RESULTS} from '../src/content-types';
import type {ResponseMeta} from '../src/types';
import {ScriptedSocket} from './helpers/scripted-socket';

const FINGERPRINT = '0x99aa06d3014798d86001c324468d497f';
const DURATION = '12us';

interface Versions {
    commit?: bigint;
    written: bigint;
    durable: bigint;
}

const ASYNC_WRITE: Versions = {commit: 1042n, written: 1041n, durable: 1039n};
const SECOND_WRITE: Versions = {commit: 1043n, written: 1043n, durable: 1042n};
const SYNC_WRITE: Versions = {commit: 1044n, written: 1044n, durable: 1044n};
const READ: Versions = {written: 1043n, durable: 1042n};
const BEYOND_DOUBLE = '9007199254740993';
const BEYOND_DOUBLE_WRITE: Versions = {commit: 9007199254740993n, written: 9007199254740993n, durable: 9007199254740993n};

function expectedMeta(versions: Versions): ResponseMeta {
    // The absent commit version must be a missing key, otherwise toEqual would accept any stand-in value.
    const meta: ResponseMeta = {
        fingerprint: FINGERPRINT,
        duration: DURATION,
        written_version: versions.written,
        durable_version: versions.durable,
    };
    if (versions.commit !== undefined) {
        meta.commit_version = versions.commit;
    }
    return meta;
}

function wireMeta(versions: Versions): Record<string, unknown> {
    // Versions must travel as decimal strings, otherwise a value above 2^53 is rounded before the client sees it.
    const meta: Record<string, unknown> = {
        fingerprint: FINGERPRINT,
        duration: DURATION,
        written_version: versions.written.toString(),
        durable_version: versions.durable.toString(),
    };
    if (versions.commit !== undefined) {
        meta.commit_version = versions.commit.toString();
    }
    return meta;
}

function expectVersions(meta: ResponseMeta | undefined, versions: Versions): void {
    // Versions must arrive as bigint, otherwise a caller comparing them compares strings or rounded doubles.
    expect(meta).toStrictEqual(expectedMeta(versions));
    expect(typeof meta!.written_version).toBe('bigint');
    expect(typeof meta!.durable_version).toBe('bigint');
    expect('commit_version' in meta!).toBe(versions.commit !== undefined);
    if (versions.commit !== undefined) {
        expect(typeof meta!.commit_version).toBe('bigint');
    }
    expect(meta!.durable_version <= meta!.written_version).toBe(true);
}

function versionHeaders(versions: Versions, contentType: string): Headers {
    // The commit header must be left out for a query, exactly as the server sends it.
    const headers = new Headers({
        'content-type': contentType,
        'x-fingerprint': FINGERPRINT,
        'x-duration': DURATION,
        'x-written-version': versions.written.toString(),
        'x-durable-version': versions.durable.toString(),
    });
    if (versions.commit !== undefined) {
        headers.set('x-commit-version', versions.commit.toString());
    }
    return headers;
}

function httpReply(versions: Versions, format: 'results' | 'rbcf' | 'json'): unknown {
    // Each format must get the body its client decodes, otherwise the reply fails before meta is read.
    if (format === 'rbcf') {
        const bytes = rbcf.encode([]);
        return {
            ok: true,
            status: 200,
            headers: versionHeaders(versions, CONTENT_TYPE_RBCF),
            arrayBuffer: () => Promise.resolve(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)),
        };
    }
    const body = format === 'results' ? {results: []} : [];
    return {
        ok: true,
        status: 200,
        headers: versionHeaders(versions, format === 'results' ? CONTENT_TYPE_RESULTS : CONTENT_TYPE_JSON),
        json: () => Promise.resolve(body),
        text: () => Promise.resolve(JSON.stringify(body)),
    };
}

function stubFetch(format: 'results' | 'rbcf' | 'json', ...replies: Versions[]): void {
    // Replies must be served in order, otherwise the two-commands case cannot tell a cached meta from a fresh one.
    const fetchMock = vi.fn();
    for (const versions of replies) {
        fetchMock.mockResolvedValueOnce(httpReply(versions, format));
    }
    vi.stubGlobal('fetch', fetchMock);
}

let sockets: ScriptedSocket[] = [];

function flush(): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, 0));
}

function last(): ScriptedSocket {
    return sockets[sockets.length - 1];
}

function u32(n: number): number[] {
    return [n & 0xff, (n >>> 8) & 0xff, (n >>> 16) & 0xff, (n >>> 24) & 0xff];
}

async function replyText(type: 'Command' | 'Query', contentType: string, body: unknown, versions: Versions): Promise<void> {
    // The reply must echo the id of the pending request, otherwise the client drops it and the call times out.
    await flush();
    const request = last().requests(type).pop();
    last().onmessage?.({
        data: JSON.stringify({
            id: request.id,
            type,
            payload: {content_type: contentType, body, meta: wireMeta(versions)},
        }),
    });
}

async function replyBinary(type: 'Command' | 'Query', versions: Versions): Promise<void> {
    // The envelope must be kind, id, meta, then rbcf bytes, exactly as the server frames a binary reply.
    await flush();
    const request = last().requests(type).pop();
    const encoder = new TextEncoder();
    const id = encoder.encode(request.id);
    const meta = encoder.encode(JSON.stringify(wireMeta(versions)));
    const parts = [0x00, ...u32(id.length), ...id, ...u32(meta.length), ...meta, ...rbcf.encode([])];
    last().onmessage?.({data: new Uint8Array(parts).buffer});
}

describe('response meta versions (mocked transport)', () => {
    beforeEach(() => {
        sockets = [];
        function WebSocket(): ScriptedSocket {
            const socket = new ScriptedSocket();
            sockets.push(socket);
            return socket;
        }
        vi.stubGlobal('WebSocket', WebSocket);
        vi.stubGlobal('window', {WebSocket});
        vi.spyOn(console, 'log').mockImplementation(() => {});
        vi.spyOn(console, 'error').mockImplementation(() => {});
    });

    afterEach(() => {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
    });

    describe.each([
        {format: 'results'},
        {format: 'rbcf'},
    ] as const)('HttpClient [$format]', ({format}) => {
        function connect(): HttpClient {
            return HttpClient.connect({url: 'http://test', timeoutMs: 5000, token: 't', format});
        }

        it('reads the commit, written and durable versions of a write from the headers', async () => {
            // A write must surface its commit version, otherwise a caller cannot wait for it to become durable.
            stubFetch(format, ASYNC_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            expectVersions(meta, ASYNC_WRITE);
        });

        it('leaves the commit version out for a query and still reads the other two', async () => {
            // A query commits nothing, so it must never report a commit version a caller would wait on.
            stubFetch(format, READ);
            const {meta} = await connect().queryWithMeta('FROM t::t', {}, []);
            expectVersions(meta, READ);
        });

        it('reads each response on its own, so versions grow across two commands', async () => {
            // The second meta must come from the second response, otherwise a caller sees a stale commit version.
            stubFetch(format, ASYNC_WRITE, SECOND_WRITE);
            const client = connect();
            const first = (await client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, [])).meta;
            const second = (await client.commandWithMeta('INSERT t::t [{ id: 2 }]', {}, [])).meta;
            expectVersions(first, ASYNC_WRITE);
            expectVersions(second, SECOND_WRITE);
            expect(second!.commit_version! > first!.commit_version!).toBe(true);
            expect(second!.written_version >= first!.written_version).toBe(true);
            expect(second!.durable_version >= first!.durable_version).toBe(true);
        });

        it('reads a durable version that covers the commit of a synced write', async () => {
            // The durable version must be read as a bigint, otherwise "9" >= "10" compares as text.
            stubFetch(format, SYNC_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            expectVersions(meta, SYNC_WRITE);
            expect(meta!.durable_version >= meta!.commit_version!).toBe(true);
        });
        it('reads a version above 2^53 exactly', async () => {
            // The text must never pass through Number, otherwise 9007199254740993 comes back as 9007199254740992.
            stubFetch(format, BEYOND_DOUBLE_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            expect(meta!.commit_version).toBe(9007199254740993n);
            expect(meta!.written_version).toBe(9007199254740993n);
            expect(meta!.durable_version).toBe(9007199254740993n);
            expect(meta!.commit_version!.toString()).toBe(BEYOND_DOUBLE);
        });

    });

    describe('JsonHttpClient', () => {
        function connect(): JsonHttpClient {
            return JsonHttpClient.connect({url: 'http://test', timeoutMs: 5000, token: 't'});
        }

        it('reads the commit, written and durable versions of a write from the headers', async () => {
            // A write must surface its commit version, otherwise a caller cannot wait for it to become durable.
            stubFetch('json', ASYNC_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]');
            expectVersions(meta, ASYNC_WRITE);
        });

        it('leaves the commit version out for a query and still reads the other two', async () => {
            // A query commits nothing, so it must never report a commit version a caller would wait on.
            stubFetch('json', READ);
            const {meta} = await connect().queryWithMeta('FROM t::t');
            expectVersions(meta, READ);
        });

        it('reads each response on its own, so versions grow across two commands', async () => {
            // The second meta must come from the second response, otherwise a caller sees a stale commit version.
            stubFetch('json', ASYNC_WRITE, SECOND_WRITE);
            const client = connect();
            const first = (await client.commandWithMeta('INSERT t::t [{ id: 1 }]')).meta;
            const second = (await client.commandWithMeta('INSERT t::t [{ id: 2 }]')).meta;
            expectVersions(first, ASYNC_WRITE);
            expectVersions(second, SECOND_WRITE);
            expect(second!.commit_version! > first!.commit_version!).toBe(true);
            expect(second!.written_version >= first!.written_version).toBe(true);
            expect(second!.durable_version >= first!.durable_version).toBe(true);
        });

        it('reads a durable version that covers the commit of a synced write', async () => {
            // The durable version must be read as a bigint, otherwise "9" >= "10" compares as text.
            stubFetch('json', SYNC_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]');
            expectVersions(meta, SYNC_WRITE);
            expect(meta!.durable_version >= meta!.commit_version!).toBe(true);
        });
        it('reads a version above 2^53 exactly', async () => {
            // The text must never pass through Number, otherwise 9007199254740993 comes back as 9007199254740992.
            stubFetch('json', BEYOND_DOUBLE_WRITE);
            const {meta} = await connect().commandWithMeta('INSERT t::t [{ id: 1 }]');
            expect(meta!.commit_version).toBe(9007199254740993n);
            expect(meta!.written_version).toBe(9007199254740993n);
            expect(meta!.durable_version).toBe(9007199254740993n);
            expect(meta!.commit_version!.toString()).toBe(BEYOND_DOUBLE);
        });

    });

    describe.each([
        {format: 'results'},
        {format: 'rbcf'},
    ] as const)('WsClient [$format]', ({format}) => {
        function reply(type: 'Command' | 'Query', versions: Versions): Promise<void> {
            return format === 'rbcf'
                ? replyBinary(type, versions)
                : replyText(type, CONTENT_TYPE_RESULTS, {results: []}, versions);
        }

        it('keeps the commit, written and durable versions of a write under their wire names', async () => {
            // The meta keys must stay as the type declares them, otherwise meta.commit_version reads undefined.
            const client = await WsClient.connect({url: 'ws://test', format});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            await reply('Command', ASYNC_WRITE);
            expectVersions((await pending).meta, ASYNC_WRITE);
            await client.disconnect();
        });

        it('leaves the commit version out for a query and still keeps the other two', async () => {
            // A query commits nothing, so it must never report a commit version a caller would wait on.
            const client = await WsClient.connect({url: 'ws://test', format});
            const pending = client.queryWithMeta('FROM t::t', {}, []);
            await reply('Query', READ);
            expectVersions((await pending).meta, READ);
            await client.disconnect();
        });

        it('reads each response on its own, so versions grow across two commands', async () => {
            // The second meta must come from the second frame, otherwise a caller sees a stale commit version.
            const client = await WsClient.connect({url: 'ws://test', format});
            const firstPending = client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            await reply('Command', ASYNC_WRITE);
            const first = (await firstPending).meta;
            const secondPending = client.commandWithMeta('INSERT t::t [{ id: 2 }]', {}, []);
            await reply('Command', SECOND_WRITE);
            const second = (await secondPending).meta;
            expectVersions(first, ASYNC_WRITE);
            expectVersions(second, SECOND_WRITE);
            expect(second!.commit_version! > first!.commit_version!).toBe(true);
            expect(second!.written_version >= first!.written_version).toBe(true);
            expect(second!.durable_version >= first!.durable_version).toBe(true);
            await client.disconnect();
        });

        it('keeps a durable version that covers the commit of a synced write', async () => {
            // The durable version must be a bigint, otherwise "9" >= "10" compares as text.
            const client = await WsClient.connect({url: 'ws://test', format});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            await reply('Command', SYNC_WRITE);
            const {meta} = await pending;
            expectVersions(meta, SYNC_WRITE);
            expect(meta!.durable_version >= meta!.commit_version!).toBe(true);
            await client.disconnect();
        });
        it('reads a version above 2^53 exactly', async () => {
            // The text must never pass through Number, otherwise 9007199254740993 comes back as 9007199254740992.
            const client = await WsClient.connect({url: 'ws://test', format});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]', {}, []);
            await reply('Command', BEYOND_DOUBLE_WRITE);
            const {meta} = await pending;
            expect(meta!.commit_version).toBe(9007199254740993n);
            expect(meta!.written_version).toBe(9007199254740993n);
            expect(meta!.durable_version).toBe(9007199254740993n);
            expect(meta!.commit_version!.toString()).toBe(BEYOND_DOUBLE);
            await client.disconnect();
        });

    });

    describe('JsonWsClient', () => {
        it('keeps the commit, written and durable versions of a write under their wire names', async () => {
            // The meta keys must stay as the type declares them, otherwise meta.commit_version reads undefined.
            const client = await JsonWsClient.connect({url: 'ws://test'});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]');
            await replyText('Command', CONTENT_TYPE_JSON, [], ASYNC_WRITE);
            expectVersions((await pending).meta, ASYNC_WRITE);
            await client.disconnect();
        });

        it('leaves the commit version out for a query and still keeps the other two', async () => {
            // A query commits nothing, so it must never report a commit version a caller would wait on.
            const client = await JsonWsClient.connect({url: 'ws://test'});
            const pending = client.queryWithMeta('FROM t::t');
            await replyText('Query', CONTENT_TYPE_JSON, [], READ);
            expectVersions((await pending).meta, READ);
            await client.disconnect();
        });

        it('reads each response on its own, so versions grow across two commands', async () => {
            // The second meta must come from the second frame, otherwise a caller sees a stale commit version.
            const client = await JsonWsClient.connect({url: 'ws://test'});
            const firstPending = client.commandWithMeta('INSERT t::t [{ id: 1 }]');
            await replyText('Command', CONTENT_TYPE_JSON, [], ASYNC_WRITE);
            const first = (await firstPending).meta;
            const secondPending = client.commandWithMeta('INSERT t::t [{ id: 2 }]');
            await replyText('Command', CONTENT_TYPE_JSON, [], SECOND_WRITE);
            const second = (await secondPending).meta;
            expectVersions(first, ASYNC_WRITE);
            expectVersions(second, SECOND_WRITE);
            expect(second!.commit_version! > first!.commit_version!).toBe(true);
            expect(second!.written_version >= first!.written_version).toBe(true);
            expect(second!.durable_version >= first!.durable_version).toBe(true);
            await client.disconnect();
        });

        it('keeps a durable version that covers the commit of a synced write', async () => {
            // The durable version must be a bigint, otherwise "9" >= "10" compares as text.
            const client = await JsonWsClient.connect({url: 'ws://test'});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]');
            await replyText('Command', CONTENT_TYPE_JSON, [], SYNC_WRITE);
            const {meta} = await pending;
            expectVersions(meta, SYNC_WRITE);
            expect(meta!.durable_version >= meta!.commit_version!).toBe(true);
            await client.disconnect();
        });
        it('reads a version above 2^53 exactly', async () => {
            // The text must never pass through Number, otherwise 9007199254740993 comes back as 9007199254740992.
            const client = await JsonWsClient.connect({url: 'ws://test'});
            const pending = client.commandWithMeta('INSERT t::t [{ id: 1 }]');
            await replyText('Command', CONTENT_TYPE_JSON, [], BEYOND_DOUBLE_WRITE);
            const {meta} = await pending;
            expect(meta!.commit_version).toBe(9007199254740993n);
            expect(meta!.written_version).toBe(9007199254740993n);
            expect(meta!.durable_version).toBe(9007199254740993n);
            expect(meta!.commit_version!.toString()).toBe(BEYOND_DOUBLE);
            await client.disconnect();
        });

    });
});
