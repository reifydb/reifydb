// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {beforeAll, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Shape} from "@reifydb/core";
import {Client, HttpClient} from "../../../src";

describe('Auth Login Tests - HTTP', () => {
    const HTTP_URL = process.env.REIFYDB_HTTP_URL || 'http://127.0.0.1:18091';

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    describe('Password Authentication', () => {
        it('should login with correct password and execute queries', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            const result = await client.loginWithPassword('alice', 'alice-pass');

            expect(result.token).toBeDefined();
            expect(result.token.length).toBeGreaterThan(0);
            expect(result.identity).toBeDefined();
            expect(result.identity.length).toBeGreaterThan(0);

            const results = await client.query('MAP {v: 42}', {}, [Shape.object({v: Shape.float64()})]);
            expect(results[0][0].v).toBe(42);
        }, 10000);

        it('should reject wrong password', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await expect(client.loginWithPassword('alice', 'wrong-password')).rejects.toThrow();
        }, 10000);

        it('should reject unknown user', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await expect(client.loginWithPassword('nonexistent', 'password')).rejects.toThrow();
        }, 10000);
    });

    describe('Token Authentication', () => {
        it('should login with correct token and execute queries', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            const result = await client.loginWithToken('bob-secret-token');

            expect(result.token).toBeDefined();
            expect(result.token.length).toBeGreaterThan(0);
            expect(result.identity).toBeDefined();
            expect(result.identity.length).toBeGreaterThan(0);

            const results = await client.query('MAP {v: 42}', {}, [Shape.object({v: Shape.float64()})]);
            expect(results[0][0].v).toBe(42);
        }, 10000);

        it('should reject wrong token', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await expect(client.loginWithToken('wrong-token')).rejects.toThrow();
        }, 10000);

        it('should reject unknown user', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await expect(client.loginWithToken('some-token')).rejects.toThrow();
        }, 10000);
    });

    describe('Sequential Logins', () => {
        it('should allow switching users via sequential logins', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});

            const resultA = await client.loginWithPassword('alice', 'alice-pass');
            expect(resultA.token).toBeDefined();

            const resultsA = await client.query('MAP {v: 1}', {}, [Shape.object({v: Shape.float64()})]);
            expect(resultsA[0][0].v).toBe(1);

            const resultB = await client.loginWithToken('bob-secret-token');
            expect(resultB.token).toBeDefined();
            expect(resultB.token).not.toBe(resultA.token);

            const resultsB = await client.query('MAP {v: 2}', {}, [Shape.object({v: Shape.float64()})]);
            expect(resultsB[0][0].v).toBe(2);
        }, 10000);
    });

    describe('Logout', () => {
        it('should logout and revoke token', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            const result = await client.loginWithPassword('alice', 'alice-pass');
            const oldToken = result.token;

            const results = await client.query('MAP {v: 1}', {}, [Shape.object({v: Shape.float64()})]);
            expect(results[0][0].v).toBe(1);

            await client.logout();

            // Verify the old token is revoked server-side
            const client2 = Client.connectHttp(HTTP_URL, {timeoutMs: 10000, token: oldToken});
            await expect(client2.query('MAP {v: 2}', {}, [Shape.object({v: Shape.float64()})])).rejects.toThrow();
        }, 10000);

        it('should handle double logout', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await client.loginWithPassword('alice', 'alice-pass');

            await client.logout();
            // Second logout is a no-op (no token)
            await client.logout();
        }, 10000);

        it('should handle logout without token', async () => {
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            // No login - logout should be a no-op
            await client.logout();
        }, 10000);

        it('should not affect other sessions', async () => {
            const clientA = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            const clientB = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});

            await clientA.loginWithPassword('alice', 'alice-pass');
            await clientB.loginWithPassword('alice', 'alice-pass');

            await clientA.logout();

            // clientB should still work
            const results = await clientB.query('MAP {v: 42}', {}, [Shape.object({v: Shape.float64()})]);
            expect(results[0][0].v).toBe(42);
        }, 10000);
    });

    describe('Method Not Enabled', () => {
        it('should throw AUTH_METHOD_NOT_ENABLED for a method the server has not declared', async () => {
            // Apps must tell a switched-off login apart from wrong credentials.
            const client = Client.connectHttp(HTTP_URL, {timeoutMs: 10000});
            await expect(client.login('github', {})).rejects.toMatchObject({
                name: 'ReifyError',
                code: 'AUTH_METHOD_NOT_ENABLED',
            });
        }, 10000);
    });
});
