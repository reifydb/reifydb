// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {beforeAll, describe, expect, it} from 'vitest';
import {Shape} from "@reifydb/core";
import {Client, HttpClient} from "../../../src";

describe('ReifyDB Client Integration Tests', () => {
    const HTTP_URL = process.env.REIFYDB_HTTP_URL || 'http://127.0.0.1:18091';
    const AUTH_TOKEN = process.env.REIFYDB_TOKEN;

    describe('HTTP Client', () => {
        let httpClient: HttpClient;

        beforeAll(async () => {
            httpClient = Client.connectHttp(HTTP_URL, {
                timeoutMs: 10000,
                token: AUTH_TOKEN
            });
        });

        it('should execute simple command', async () => {
            const results = await httpClient.command(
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
            const results = await httpClient.query(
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
