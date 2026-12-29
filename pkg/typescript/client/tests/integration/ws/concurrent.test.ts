// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Client, WsClient} from "../../../src";
import {Shape} from "@reifydb/core";

describe.each([
    {format: "results"},
    {format: "rbcf"},
] as const)('Concurrent requests [$format]', ({format}) => {
    let wsClient: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);


    beforeEach(async () => {
        try {
            wsClient = await Client.connectWs(process.env.REIFYDB_WS_URL, {
                timeoutMs: 10000,
                token: process.env.REIFYDB_TOKEN,
                format,
            });
        } catch (error) {
            console.error('❌ WebSocket connection failed:', error);
            throw error;
        }
    }, 15000);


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

    describe('admin', () => {
        it('should handle multiple concurrent requests', async () => {
            const [result1, result2, result3] = await Promise.all([
                wsClient.admin(
                    'MAP {result: 1};',
                    {},
                    [Shape.object({result: Shape.int32Value()})]
                ),
                wsClient.admin(
                    'MAP { a: 2, b: 3 };',
                    {},
                    [Shape.object({a: Shape.int32Value(), b: Shape.int32Value()})]
                ),
                wsClient.admin(
                    "MAP {result: 'ReifyDB'};",
                    {},
                    [Shape.object({result: Shape.utf8Value()})]
                )
            ]);

            expect(result1[0][0].result.value).toBe(1);
            expect(result2[0][0].a.value).toBe(2);
            expect(result2[0][0].b.value).toBe(3);
            expect(result3[0][0].result.value).toBe('ReifyDB');
        });
    });

    describe('command', () => {
        it('should handle multiple concurrent requests', async () => {
            const [result1, result2, result3] = await Promise.all([
                wsClient.command(
                    'MAP {result: 1};',
                    {},
                    [Shape.object({result: Shape.int32Value()})]
                ),
                wsClient.command(
                    'MAP { a: 2, b: 3 };',
                    {},
                    [Shape.object({a: Shape.int32Value(), b: Shape.int32Value()})]
                ),
                wsClient.command(
                    "MAP {result: 'ReifyDB'};",
                    {},
                    [Shape.object({result: Shape.utf8Value()})]
                )
            ]);

            expect(result1[0][0].result.value).toBe(1);
            expect(result2[0][0].a.value).toBe(2);
            expect(result2[0][0].b.value).toBe(3);
            expect(result3[0][0].result.value).toBe('ReifyDB');
        });
    });


    describe('query', () => {
        it('should handle multiple concurrent requests', async () => {
            const [result1, result2, result3] = await Promise.all([
                wsClient.query(
                    'MAP {result: 1};',
                    {},
                    [Shape.object({result: Shape.int32Value()})]
                ),
                wsClient.query(
                    'MAP { a: 2, b: 3 };',
                    {},
                    [Shape.object({a: Shape.int32Value(), b: Shape.int32Value()})]
                ),
                wsClient.query(
                    "MAP {result: 'ReifyDB'};",
                    {},
                    [Shape.object({result: Shape.utf8Value()})]
                )
            ]);

            expect(result1[0][0].result.value).toBe(1);
            expect(result2[0][0].a.value).toBe(2);
            expect(result2[0][0].b.value).toBe(3);
            expect(result3[0][0].result.value).toBe('ReifyDB');
        });
    });

    describe('admin & query mixed', () => {
        it('should handle multiple concurrent requests', async () => {
            const [result1, result2, result3] = await Promise.all([
                wsClient.admin(
                    'MAP {result: 1};',
                    {},
                    [Shape.object({result: Shape.int32Value()})]
                ),
                wsClient.query(
                    'MAP { a: 2, b: 3 };',
                    {},
                    [Shape.object({a: Shape.int32Value(), b: Shape.int32Value()})]
                ),
                wsClient.admin(
                    "MAP {result: 'ReifyDB'};",
                    {},
                    [Shape.object({result: Shape.utf8Value()})]
                )
            ]);

            expect(result1[0][0].result.value).toBe(1);
            expect(result2[0][0].a.value).toBe(2);
            expect(result2[0][0].b.value).toBe(3);
            expect(result3[0][0].result.value).toBe('ReifyDB');
        });
    });

    describe('command & query mixed', () => {
        it('should handle multiple concurrent requests', async () => {
            const [result1, result2, result3] = await Promise.all([
                wsClient.command(
                    'MAP {result: 1};',
                    {},
                    [Shape.object({result: Shape.int32Value()})]
                ),
                wsClient.query(
                    'MAP { a: 2, b: 3 };',
                    {},
                    [Shape.object({a: Shape.int32Value(), b: Shape.int32Value()})]
                ),
                wsClient.command(
                    "MAP {result: 'ReifyDB'};",
                    {},
                    [Shape.object({result: Shape.utf8Value()})]
                )
            ]);

            expect(result1[0][0].result.value).toBe(1);
            expect(result2[0][0].a.value).toBe(2);
            expect(result2[0][0].b.value).toBe(3);
            expect(result3[0][0].result.value).toBe('ReifyDB');
        });
    });
});
