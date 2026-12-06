// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Shape} from "@reifydb/core";
import {Client, WsClient} from "../../../src";

// The server encodes a call response in the CLIENT's requested wire format, falling back to the
// binding's declared format only when the client asks for none. These tests prove that by pointing
// a client at a binding whose declared format differs from the client's decoder: before the server
// honored the client format, WsClient (which decodes frames/rbcf, not json rows) returned empty or
// wrong data against a json binding, and a json-configured WsClient returned the raw envelope
// against a frames binding. Each case below would fail without the server-side format honoring.
describe('WS wire-format adherence', () => {
    const WS_URL = process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    const suffix = `${Date.now()}_${Math.floor(Math.random() * 1e9)}`;
    const ns = `wf_ws_${suffix}`;
    const jsonBinding = `wf_json_${suffix}`;
    const framesBinding = `wf_frames_${suffix}`;

    let root: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
        root = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN});

        await root.admin(`CREATE NAMESPACE ${ns}`, {}, []);
        await root.admin(`CREATE PROCEDURE ${ns}::greet AS { MAP { result: 42 } }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_json FOR ${ns}::greet WITH { name: "${jsonBinding}", format: "json" }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_frames FOR ${ns}::greet WITH { name: "${framesBinding}", format: "frames" }`, {}, []);
    }, 30000);

    afterAll(async () => {
        if (root) root.disconnect();
    });

    it('a frames client decodes a JSON-format binding', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'frames'});
        try {
            const frames = await client.call(jsonBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(frames[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);

    it('a json client decodes a frames-format binding', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'json'});
        try {
            // The json wire writes every number as text so nothing is rounded on the way, and the
            // response carries the column types alongside the rows. The client reads both, so a shape
            // resolves here to the same value the frames and rbcf paths produce.
            const frames = await client.call(framesBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(frames[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);

    it('an rbcf client decodes a JSON-format binding via the binary path', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'rbcf'});
        try {
            const frames = await client.call(jsonBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(frames[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);
});
