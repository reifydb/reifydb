// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Shape} from "@reifydb/core";
import {Client, WsClient} from "../../../src";

// The server encodes a call response in the CLIENT's requested wire format, falling back to the
// binding's declared format only when the client asks for none. These tests prove that by pointing
// a client at a binding whose declared format differs from the client's decoder: before the server
// honored the client format, WsClient (which decodes results/rbcf, not json rows) returned empty or
// wrong data against a json binding, and a json-configured WsClient returned the raw envelope
// against a results binding. Each case below would fail without the server-side format honoring.
describe('WS wire-format adherence', () => {
    const WS_URL = process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    const suffix = `${Date.now()}_${Math.floor(Math.random() * 1e9)}`;
    const ns = `wf_ws_${suffix}`;
    const jsonBinding = `wf_json_${suffix}`;
    const resultsBinding = `wf_results_${suffix}`;

    let root: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
        root = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN});

        await root.admin(`CREATE NAMESPACE ${ns}`, {}, []);
        await root.admin(`CREATE PROCEDURE ${ns}::greet AS { MAP { result: 42 } }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_json FOR ${ns}::greet WITH { name: "${jsonBinding}", format: "json" }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_results FOR ${ns}::greet WITH { name: "${resultsBinding}", format: "results" }`, {}, []);
    }, 30000);

    afterAll(async () => {
        if (root) root.disconnect();
    });

    it('a results client decodes a JSON-format binding', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'results'});
        try {
            const results = await client.call(jsonBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(results[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);

    it('a json client decodes a results-format binding', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'json'});
        try {
            // The json wire writes every number as text so nothing is rounded on the way, and the
            // response carries the column types alongside the rows. The client reads both, so a shape
            // resolves here to the same value the results and rbcf paths produce.
            const results = await client.call(resultsBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(results[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);

    it('an rbcf client decodes a JSON-format binding via the binary path', async () => {
        const client = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN, format: 'rbcf'});
        try {
            const results = await client.call(jsonBinding, {}, [Shape.object({result: Shape.float64()})]);
            expect(results[0][0].result).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);
});
