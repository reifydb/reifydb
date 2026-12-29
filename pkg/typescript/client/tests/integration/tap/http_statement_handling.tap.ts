// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { beforeAll, describe, expect, it } from 'vitest';
import { Client, HttpClient } from '../../../src';
import { Shape } from '@reifydb/core';

describe('Statement Handling', () => {
    let httpClient: HttpClient;

    beforeAll(async () => {
        httpClient = Client.connectHttp(process.env.REIFYDB_HTTP_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN
        });
    });

    describe('command', () => {

        it('no_statements', async () => {
            const results = await httpClient.command(
                '',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('single_empty_statement', async () => {
            const results = await httpClient.command(
                ';',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('many_empty_statements', async () => {
            const results = await httpClient.command(
                ';;;;;',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('mixed_empty_and_non_empty', async () => {
            const results = await httpClient.command(
                ';OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}',
                null,
                [
                    Shape.object({ one: Shape.int32() }),
                    Shape.object({ two: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(2);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].one).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].two).toBe(2);
        }, 1000);

        it('single_statement_with_semicolon', async () => {
            const results = await httpClient.command(
                'MAP {result: 1};',
                null,
                [Shape.object({ result: Shape.int32() })]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);
        }, 1000);

        it('multiple_statements_same_structure', async () => {
            const results = await httpClient.command(
                'OUTPUT MAP {result: 1};OUTPUT MAP {result: 2};OUTPUT MAP {result: 3};',
                null,
                [
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ result: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(3);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].result).toBe(2);

            // Result set 3
            expect(results[2]).toHaveLength(1);
            expect(results[2][0].result).toBe(3);
        }, 1000);

        it('multiple_statements_different_structure', async () => {
            const results = await httpClient.command(
                "OUTPUT MAP {result: 1};OUTPUT MAP { a: 2, b: 3 };OUTPUT MAP {result: 'ReifyDB'};",
                null,
                [
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ a: Shape.int32(), b: Shape.int32() }),
                    Shape.object({ result: Shape.utf8() })
                ]
            );
            expect(results).toHaveLength(3);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].a).toBe(2);
            expect(results[1][0].b).toBe(3);

            // Result set 3
            expect(results[2]).toHaveLength(1);
            expect(results[2][0].result).toBe('ReifyDB');
        }, 1000);

        it('statement_without_trailing_semicolon', async () => {
            const results = await httpClient.command(
                'MAP {x: 1}',
                null,
                [Shape.object({ x: Shape.int32() })]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].x).toBe(1);
        }, 1000);

        it('multiple_statements_no_trailing_semicolon', async () => {
            const results = await httpClient.command(
                'OUTPUT MAP {x: 1};OUTPUT MAP {y: 2}',
                null,
                [
                    Shape.object({ x: Shape.int32() }),
                    Shape.object({ y: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(2);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].x).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].y).toBe(2);
        }, 1000);

        it('statement_with_whitespace', async () => {
            const results = await httpClient.command(
                '  OUTPUT MAP {result: 1}  ;  OUTPUT MAP {result: 2}  ',
                null,
                [
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ result: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(2);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].result).toBe(2);
        }, 1000);
    });

    describe('query', () => {

        it('query_no_statements', async () => {
            const results = await httpClient.query(
                '',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('query_single_empty_statement', async () => {
            const results = await httpClient.query(
                ';',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('query_many_empty_statements', async () => {
            const results = await httpClient.query(
                ';;;;;',
                null,
                []
            );
            expect(results).toHaveLength(0);
        }, 1000);

        it('query_mixed_empty_and_non_empty', async () => {
            const results = await httpClient.query(
                ';OUTPUT MAP {one: 1} ;;;OUTPUT MAP {two: 2}',
                null,
                [
                    Shape.object({ one: Shape.int32() }),
                    Shape.object({ two: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(2);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].one).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].two).toBe(2);
        }, 1000);

        it('query_single_statement_with_semicolon', async () => {
            const results = await httpClient.query(
                'MAP {result: 1};',
                null,
                [Shape.object({ result: Shape.int32() })]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);
        }, 1000);

        it('query_multiple_statements_same_structure', async () => {
            const results = await httpClient.query(
                'OUTPUT MAP {result: 1};OUTPUT MAP {result: 2};OUTPUT MAP {result: 3};',
                null,
                [
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ result: Shape.int32() })
                ]
            );
            expect(results).toHaveLength(3);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].result).toBe(2);

            // Result set 3
            expect(results[2]).toHaveLength(1);
            expect(results[2][0].result).toBe(3);
        }, 1000);

        it('query_multiple_statements_different_structure', async () => {
            const results = await httpClient.query(
                "OUTPUT MAP {result: 1};OUTPUT MAP { a: 2, b: 3 };OUTPUT MAP {result: 'ReifyDB'};",
                null,
                [
                    Shape.object({ result: Shape.int32() }),
                    Shape.object({ a: Shape.int32(), b: Shape.int32() }),
                    Shape.object({ result: Shape.utf8() })
                ]
            );
            expect(results).toHaveLength(3);

            // Result set 1
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBe(1);

            // Result set 2
            expect(results[1]).toHaveLength(1);
            expect(results[1][0].a).toBe(2);
            expect(results[1][0].b).toBe(3);

            // Result set 3
            expect(results[2]).toHaveLength(1);
            expect(results[2][0].result).toBe('ReifyDB');
        }, 1000);
    });
});
