// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {beforeAll, describe, expect, it} from 'vitest';
import {Client, HttpClient} from "../../../src";
import {Shape} from "@reifydb/core";

describe('Ordinal Parameters - Primitive Types', () => {
    let httpClient: HttpClient;

    beforeAll(async () => {
        httpClient = Client.connectHttp(process.env.REIFYDB_HTTP_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN
        });
    });

    describe('command_ordinal', () => {
        it('bool_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [true],
                [Shape.object({result: Shape.bool()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: true}]);
        });

        it('int8_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [42],
                [Shape.object({result: Shape.int8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 42}]);
        });

        it('int16_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [1234],
                [Shape.object({result: Shape.int16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 1234}]);
        });

        it('int32_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [12345678],
                [Shape.object({result: Shape.int32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 12345678}]);
        });

        it('int64_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [BigInt("9223372036854775807")],
                [Shape.object({result: Shape.int64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("9223372036854775807")}]);
        });

        it('int128_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [BigInt("170141183460469231731687303715884105727")],
                [Shape.object({result: Shape.int128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("170141183460469231731687303715884105727")}]);
        });

        it('uint8_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [255],
                [Shape.object({result: Shape.uint8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 255}]);
        });

        it('uint16_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [65535],
                [Shape.object({result: Shape.uint16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 65535}]);
        });

        it('uint32_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [4294967295],
                [Shape.object({result: Shape.uint32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 4294967295n}]);
        });

        it('uint64_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [BigInt("18446744073709551615")],
                [Shape.object({result: Shape.uint64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("18446744073709551615")}]);
        });

        it('uint128_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [BigInt("340282366920938463463374607431768211455")],
                [Shape.object({result: Shape.uint128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("340282366920938463463374607431768211455")}]);
        });

        it('float32_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [3.14],
                [Shape.object({result: Shape.float32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.14, 2);
        });

        it('float64_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                [3.141592653589793],
                [Shape.object({result: Shape.float64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 10);
        });

        it('decimal_param', async () => {
            const results = await httpClient.command(
                "MAP {result: $1}",
                ["123.456789"],
                [Shape.object({result: Shape.decimal()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: "123.456789"}]);
        });
    });

    describe('query_ordinal', () => {
        it('bool_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [true],
                [Shape.object({result: Shape.bool()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: true}]);
        });

        it('int8_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [42],
                [Shape.object({result: Shape.int8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 42}]);
        });

        it('int16_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [1234],
                [Shape.object({result: Shape.int16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 1234}]);
        });

        it('int32_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [12345678],
                [Shape.object({result: Shape.int32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 12345678}]);
        });

        it('int64_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [BigInt("9223372036854775807")],
                [Shape.object({result: Shape.int64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("9223372036854775807")}]);
        });

        it('int128_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [BigInt("170141183460469231731687303715884105727")],
                [Shape.object({result: Shape.int128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("170141183460469231731687303715884105727")}]);
        });

        it('uint8_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [255],
                [Shape.object({result: Shape.uint8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 255}]);
        });

        it('uint16_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [65535],
                [Shape.object({result: Shape.uint16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 65535}]);
        });

        it('uint32_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [4294967295],
                [Shape.object({result: Shape.uint32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 4294967295n}]);
        });

        it('uint64_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [BigInt("18446744073709551615")],
                [Shape.object({result: Shape.uint64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("18446744073709551615")}]);
        });

        it('uint128_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [BigInt("340282366920938463463374607431768211455")],
                [Shape.object({result: Shape.uint128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("340282366920938463463374607431768211455")}]);
        });

        it('float32_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [3.14],
                [Shape.object({result: Shape.float32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.14, 2);
        });

        it('float64_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                [3.141592653589793],
                [Shape.object({result: Shape.float64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 10);
        });

        it('decimal_param', async () => {
            const results = await httpClient.query(
                "MAP {result: $1}",
                ["123.456789"],
                [Shape.object({result: Shape.decimal()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: "123.456789"}]);
        });

        it('multiple_params', async () => {
            const results = await httpClient.query(
                "MAP { sum: $1 + $2, name: $3 }",
                [10, 20, "test"],
                [Shape.object({sum: Shape.int32(), name: Shape.utf8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{sum: 30, name: "test"}]);
        });
    });
});
