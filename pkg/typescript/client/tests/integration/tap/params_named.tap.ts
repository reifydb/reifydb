// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {afterEach, beforeAll, beforeEach, describe, expect, it} from 'vitest';
import {waitForDatabase} from "../setup";
import {Client, WsClient} from "../../../src";
import {Shape} from "@reifydb/core";

describe('Named Parameters - Primitive Types', () => {
    let wsClient: WsClient;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    beforeEach(async () => {
        try {
            wsClient = await Client.connectWs(process.env.REIFYDB_WS_URL, {
                timeoutMs: 10000,
                token: process.env.REIFYDB_TOKEN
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

    describe('command_named', () => {
        it('bool_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $bool_val}",
                {bool_val: true},
                [Shape.object({result: Shape.bool()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: true}]);
        });

        it('int8_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $int8_val}",
                {int8_val: 42},
                [Shape.object({result: Shape.int8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 42}]);
        });

        it('int16_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $int16_val}",
                {int16_val: 1234},
                [Shape.object({result: Shape.int16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 1234}]);
        });

        it('int32_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $int32_val}",
                {int32_val: 12345678},
                [Shape.object({result: Shape.int32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 12345678}]);
        });

        it('int64_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $int64_val}",
                {int64_val: BigInt("9223372036854775807")},
                [Shape.object({result: Shape.int64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("9223372036854775807")}]);
        });

        it('int128_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $int128_val}",
                {int128_val: BigInt("170141183460469231731687303715884105727")},
                [Shape.object({result: Shape.int128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("170141183460469231731687303715884105727")}]);
        });

        it('uint8_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $uint8_val}",
                {uint8_val: 255},
                [Shape.object({result: Shape.uint8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 255}]);
        });

        it('uint16_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $uint16_val}",
                {uint16_val: 65535},
                [Shape.object({result: Shape.uint16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 65535}]);
        });

        it('uint32_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $uint32_val}",
                {uint32_val: 4294967295},
                [Shape.object({result: Shape.uint32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 4294967295n}]);
        });

        it('uint64_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $uint64_val}",
                {uint64_val: BigInt("18446744073709551615")},
                [Shape.object({result: Shape.uint64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("18446744073709551615")}]);
        });

        it('uint128_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $uint128_val}",
                {uint128_val: BigInt("340282366920938463463374607431768211455")},
                [Shape.object({result: Shape.uint128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("340282366920938463463374607431768211455")}]);
        });

        it('float32_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $float32_val}",
                {float32_val: 3.14},
                [Shape.object({result: Shape.float32()})]
            );
            expect(results).toHaveLength(1);
            // Use approximate comparison for floats
            expect(results[0][0].result).toBeCloseTo(3.14, 2);
        });

        it('float64_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $float64_val}",
                {float64_val: 3.141592653589793},
                [Shape.object({result: Shape.float64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 10);
        });

        it('decimal_param', async () => {
            const results = await wsClient.command(
                "MAP {result: $decimal_val}",
                {decimal_val: "123.456789"},
                [Shape.object({result: Shape.decimal()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: "123.456789"}]);
        });
    });

    describe('query_named', () => {
        it('bool_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $bool_val}",
                {bool_val: true},
                [Shape.object({result: Shape.bool()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: true}]);
        });

        it('int8_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $int8_val}",
                {int8_val: 42},
                [Shape.object({result: Shape.int8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 42}]);
        });

        it('int16_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $int16_val}",
                {int16_val: 1234},
                [Shape.object({result: Shape.int16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 1234}]);
        });

        it('int32_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $int32_val}",
                {int32_val: 12345678},
                [Shape.object({result: Shape.int32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 12345678}]);
        });

        it('int64_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $int64_val}",
                {int64_val: BigInt("9223372036854775807")},
                [Shape.object({result: Shape.int64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("9223372036854775807")}]);
        });

        it('int128_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $int128_val}",
                {int128_val: BigInt("170141183460469231731687303715884105727")},
                [Shape.object({result: Shape.int128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("170141183460469231731687303715884105727")}]);
        });

        it('uint8_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $uint8_val}",
                {uint8_val: 255},
                [Shape.object({result: Shape.uint8()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 255}]);
        });

        it('uint16_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $uint16_val}",
                {uint16_val: 65535},
                [Shape.object({result: Shape.uint16()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 65535}]);
        });

        it('uint32_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $uint32_val}",
                {uint32_val: 4294967295},
                [Shape.object({result: Shape.uint32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: 4294967295n}]);
        });

        it('uint64_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $uint64_val}",
                {uint64_val: BigInt("18446744073709551615")},
                [Shape.object({result: Shape.uint64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("18446744073709551615")}]);
        });

        it('uint128_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $uint128_val}",
                {uint128_val: BigInt("340282366920938463463374607431768211455")},
                [Shape.object({result: Shape.uint128()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: BigInt("340282366920938463463374607431768211455")}]);
        });

        it('float32_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $float32_val}",
                {float32_val: 3.14},
                [Shape.object({result: Shape.float32()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.14, 2);
        });

        it('float64_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $float64_val}",
                {float64_val: 3.141592653589793},
                [Shape.object({result: Shape.float64()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 10);
        });

        it('decimal_param', async () => {
            const results = await wsClient.query(
                "MAP {result: $decimal_val}",
                {decimal_val: "123.456789"},
                [Shape.object({result: Shape.decimal()})]
            );
            expect(results).toHaveLength(1);
            expect(results[0]).toEqual([{result: "123.456789"}]);
        });
    });
});