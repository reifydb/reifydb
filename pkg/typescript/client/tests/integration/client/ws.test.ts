// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Shape} from "@reifydb/core";
import {Client, WsClient} from "../../../src";

describe('ReifyDB Client Integration Tests', () => {
    const WS_URL = process.env.REIFYDB_WS_URL || 'ws://127.0.0.1:18090';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    describe('WebSocket Client', () => {
        let wsClient: WsClient;

        beforeEach(async () => {
            try {
                wsClient = await Client.connectWs(WS_URL, {
                    timeoutMs: 10000,
                    token: AUTH_TOKEN
                });
            } catch (error) {
                console.error('❌ WebSocket connection failed:', error);
                throw error;
            }
        }, 15000); // 15 second timeout

        afterEach(async () => {
            if (wsClient) {
                try {
                    wsClient.disconnect();
                } catch (error) {
                    console.error('⚠️ Error during disconnect:', error);
                }
                wsClient = null;
            }
        });

        it('should execute simple command', async () => {
            const results = await wsClient.command(
                'MAP {result: 42}',
                {},
                [
                    Shape.object({result: Shape.float64()}),
                ]
            );

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);

            expect(results[0][0].result).toBe(42);
        }, 10000);

        it('should execute simple query', async () => {
            const results = await wsClient.query(
                'MAP {result: 42}',
                {},
                [
                    Shape.object({result: Shape.float64()}),
                ]
            );

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);

            expect(results[0][0].result).toBe(42);
        }, 10000);
    });
});