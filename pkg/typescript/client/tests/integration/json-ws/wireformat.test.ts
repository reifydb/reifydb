// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Client, JsonWsClient, WsClient} from "../../../src";

// JsonWsClient is json-only: it decodes text json rows and silently drops binary frames. Before the
// server honored the client's requested format, calling a results-format binding returned the raw
// {results} envelope (no rows) and calling an rbcf-format binding dropped the binary response
// entirely (the request would hang). Now the client always requests json and the server honors it,
// so a JsonWsClient can invoke a binding of any declared format.
describe('JsonWs wire-format adherence', () => {
    const WS_URL = process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    const suffix = `${Date.now()}_${Math.floor(Math.random() * 1e9)}`;
    const ns = `wf_jsonws_${suffix}`;
    const resultsBinding = `wf_results_${suffix}`;
    const rbcfBinding = `wf_rbcf_${suffix}`;

    let root: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
        root = await Client.connectWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN});

        await root.admin(`CREATE NAMESPACE ${ns}`, {}, []);
        await root.admin(`CREATE PROCEDURE ${ns}::greet AS { MAP { result: 42 } }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_results FOR ${ns}::greet WITH { name: "${resultsBinding}", format: "results" }`, {}, []);
        await root.admin(`CREATE WS BINDING ${ns}::greet_rbcf FOR ${ns}::greet WITH { name: "${rbcfBinding}", format: "rbcf" }`, {}, []);
    }, 30000);

    afterAll(async () => {
        if (root) root.disconnect();
    });

    it('decodes a results-format binding as json rows', async () => {
        const client = await Client.connectJsonWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN});
        try {
            const rows = await client.call(resultsBinding, {});
            expect(rows[0][0].result.value).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);

    it('decodes an rbcf-format binding as json rows (binary would otherwise be dropped)', async () => {
        const client = await Client.connectJsonWs(WS_URL, {timeoutMs: 10000, token: AUTH_TOKEN});
        try {
            const rows = await client.call(rbcfBinding, {});
            expect(rows[0][0].result.value).toBe(42);
        } finally {
            client.disconnect();
        }
    }, 10000);
});
