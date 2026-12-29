// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Client, JsonWsClient} from "../../../src";

describe('ReifyDB Client Integration Tests', () => {
    const WS_URL = process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    describe('JSON WebSocket Client', () => {
        let wsClient: JsonWsClient;

        beforeEach(async () => {
            try {
                wsClient = await Client.connectJsonWs(WS_URL, {
                    timeoutMs: 10000,
                    token: AUTH_TOKEN
                });
            } catch (error) {
                console.error('WebSocket connection failed:', error);
                throw error;
            }
        }, 15000);

        afterEach(async () => {
            if (wsClient) {
                try {
                    wsClient.disconnect();
                } catch (error) {
                    console.error('Error during disconnect:', error);
                }
                wsClient = null;
            }
        });

        it('should execute simple command', async () => {
            const results = await wsClient.command('MAP {result: 42}');

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result.value).toBe(42);
        }, 10000);

        it('should execute simple query', async () => {
            const results = await wsClient.query('MAP {result: 42}');

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result.value).toBe(42);
        }, 10000);
    });
});
