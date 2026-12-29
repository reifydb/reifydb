// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {beforeAll, describe, expect, it} from 'vitest';
import {Client, JsonHttpClient} from "../../../src";
import {assertMeta} from "../helpers";


describe('Statement', () => {
    let httpClient: JsonHttpClient;

    beforeAll(async () => {
        httpClient = Client.connectJsonHttp(process.env.REIFYDB_HTTP_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN,
        });
    });

    describe('admin', () => {

        it('no statements', async () => {
            const results = await httpClient.admin('');
            expect(results).toHaveLength(0);
        }, 1000);

        it('single empty statement', async () => {
            const results = await httpClient.admin(';');
            expect(results).toHaveLength(0);
        }, 1000);


        it('many empty statement', async () => {
            const results = await httpClient.admin(';;;;;');
            expect(results).toHaveLength(0);
        }, 1000);

        it('mixed empty and non empty', async () => {
            const results = await httpClient.admin(
                ';OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}'
            );
            expect(results).toHaveLength(2);

            expect(results[0]).toHaveLength(1);
            expect(results[0][0].one.value).toBe(1);

            expect(results[1]).toHaveLength(1);
            expect(results[1][0].two.value).toBe(2);

        }, 1000);

        it('single statement', async () => {
            const results = await httpClient.admin('MAP {result: 1};');

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result.value).toBe(1);
        }, 1000);

        it('multiple statements, but same structure', async () => {
            const results = await httpClient.admin(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP {result: 2};' +
                'OUTPUT MAP {result: 3};'
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);
            expect(results[1][0].result.value).toBe(2);
            expect(results[2][0].result.value).toBe(3);
        }, 1000);

        it('multiple statements, different structure', async () => {
            const results = await httpClient.admin(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP { a: 2, b: 3 };' +
                "OUTPUT MAP {result: 'ReifyDB'};"
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);

            expect(results[1][0].a.value).toBe(2);
            expect(results[1][0].b.value).toBe(3);

            expect(results[2][0].result.value).toBe("ReifyDB");
        }, 1000);
    });

    describe('command', () => {

        it('no statements', async () => {
            const results = await httpClient.command('');
            expect(results).toHaveLength(0);
        }, 1000);

        it('single empty statement', async () => {
            const results = await httpClient.command(';');
            expect(results).toHaveLength(0);
        }, 1000);


        it('many empty statement', async () => {
            const results = await httpClient.command(';;;;;');
            expect(results).toHaveLength(0);
        }, 1000);

        it('mixed empty and non empty', async () => {
            const results = await httpClient.command(
                ';OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}'
            );
            expect(results).toHaveLength(2);

            expect(results[0]).toHaveLength(1);
            expect(results[0][0].one.value).toBe(1);

            expect(results[1]).toHaveLength(1);
            expect(results[1][0].two.value).toBe(2);

        }, 1000);

        it('single statement', async () => {
            const results = await httpClient.command('MAP {result: 1};');

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result.value).toBe(1);
        }, 1000);

        it('multiple statements, but same structure', async () => {
            const results = await httpClient.command(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP {result: 2};' +
                'OUTPUT MAP {result: 3};'
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);
            expect(results[1][0].result.value).toBe(2);
            expect(results[2][0].result.value).toBe(3);
        }, 1000);

        it('multiple statements, different structure', async () => {
            const results = await httpClient.command(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP { a: 2, b: 3 };' +
                "OUTPUT MAP {result: 'ReifyDB'};"
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);

            expect(results[1][0].a.value).toBe(2);
            expect(results[1][0].b.value).toBe(3);

            expect(results[2][0].result.value).toBe("ReifyDB");
        }, 1000);
    });


    describe('query', () => {

        it('no statements', async () => {
            const results = await httpClient.query('');
            expect(results).toHaveLength(0);
        }, 1000);

        it('single empty statement', async () => {
            const results = await httpClient.query(';');
            expect(results).toHaveLength(0);
        }, 1000);


        it('many empty statement', async () => {
            const results = await httpClient.query(';;;;;');
            expect(results).toHaveLength(0);
        }, 1000);

        it('mixed empty and non empty', async () => {
            const results = await httpClient.query(
                ';OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}'
            );
            expect(results).toHaveLength(2);

            expect(results[0]).toHaveLength(1);
            expect(results[0][0].one.value).toBe(1);

            expect(results[1]).toHaveLength(1);
            expect(results[1][0].two.value).toBe(2);

        }, 1000);

        it('single statement', async () => {
            const results = await httpClient.query('MAP {result: 1};');

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result.value).toBe(1);
        }, 1000);

        it('multiple statements, but same structure', async () => {
            const results = await httpClient.query(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP {result: 2};' +
                'OUTPUT MAP {result: 3};'
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);
            expect(results[1][0].result.value).toBe(2);
            expect(results[2][0].result.value).toBe(3);
        }, 1000);

        it('multiple statements, different structure', async () => {
            const results = await httpClient.query(
                'OUTPUT MAP {result: 1};' +
                'OUTPUT MAP { a: 2, b: 3 };' +
                "OUTPUT MAP {result: 'ReifyDB'};"
            );

            expect(results).toHaveLength(3);

            expect(results[0]).toHaveLength(1);
            expect(results[1]).toHaveLength(1);
            expect(results[2]).toHaveLength(1);

            expect(results[0][0].result.value).toBe(1);

            expect(results[1][0].a.value).toBe(2);
            expect(results[1][0].b.value).toBe(3);

            expect(results[2][0].result.value).toBe("ReifyDB");
        }, 1000);

    });

    describe('with_meta', () => {
        it('admin', async () => {
            const { data, meta } = await httpClient.adminWithMeta(';');
            expect(data).toHaveLength(0);
            expect(meta).toBeDefined();
            assertMeta(meta, '0x99aa06d3014798d86001c324468d497f');
        });

        it('command', async () => {
            const { data, meta } = await httpClient.commandWithMeta(';');
            expect(data).toHaveLength(0);
            expect(meta).toBeDefined();
            assertMeta(meta, '0x99aa06d3014798d86001c324468d497f');
        });

        it('query', async () => {
            const { data, meta } = await httpClient.queryWithMeta(';');
            expect(data).toHaveLength(0);
            expect(meta).toBeDefined();
            assertMeta(meta, '0x99aa06d3014798d86001c324468d497f');
        });
    });

});

