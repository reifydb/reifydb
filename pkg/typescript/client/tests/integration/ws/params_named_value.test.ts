// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from "vitest";
import {Client, WsClient} from "../../../src";
import {waitForDatabase} from "../setup";
import {
    BoolValue, Int8Value, Int16Value, Int32Value, Int64Value, Int128Value,
    Uint8Value, Uint16Value, Uint32Value, Uint64Value, Uint128Value,
    Float32Value, Float64Value, DecimalValue, Utf8Value, BlobValue,
    DateValue, TimeValue, DateTimeValue, DurationValue,
    Uuid4Value, Uuid7Value, NoneValue, IdentityIdValue,
    Shape
} from "@reifydb/core";
import { expectSingleValueResult } from "./test-helper";

describe.each([
    {format: "results"},
    {format: "rbcf"},
] as const)('Named Parameters (value) [$format]', ({format}) => {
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

        it('Bool', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new BoolValue(true) },
                [Shape.object({result: Shape.boolValue()})]
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int8Value(42) },
                [Shape.object({result: Shape.int8Value()})]
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int16Value(1234) },
                [Shape.object({result: Shape.int16Value()})]
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) },
                [Shape.object({result: Shape.int32Value()})]
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("9223372036854775807")) },
                [Shape.object({result: Shape.int64Value()})]
            );

            expectSingleValueResult(results, new Int64Value(BigInt("9223372036854775807")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) },
                [Shape.object({result: Shape.int128Value()})]
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint8Value(255) },
                [Shape.object({result: Shape.uint8Value()})]
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) },
                [Shape.object({result: Shape.uint16Value()})]
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) },
                [Shape.object({result: Shape.uint32Value()})]
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("18446744073709551615")) },
                [Shape.object({result: Shape.uint64Value()})]
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("18446744073709551615")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) },
                [Shape.object({result: Shape.uint128Value()})]
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) },
                [Shape.object({result: Shape.float32Value()})]
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) },
                [Shape.object({result: Shape.float64Value()})]
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") },
                [Shape.object({result: Shape.decimalValue()})]
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") },
                [Shape.object({result: Shape.utf8Value()})]
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new BlobValue(data) },
                [Shape.object({result: Shape.blobValue()})]
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DateValue(date) },
                [Shape.object({result: Shape.dateValue()})]
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") },
                [Shape.object({result: Shape.timeValue()})]
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) },
                [Shape.object({result: Shape.dateTimeValue()})]
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") },
                [Shape.object({result: Shape.durationValue()})]
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) },
                [Shape.object({result: Shape.uuid4Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) },
                [Shape.object({result: Shape.uuid7Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) },
                [Shape.object({result: Shape.identityIdValue()})]
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') },
                []
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

    describe('command', () => {

        it('Bool', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new BoolValue(true) },
                [Shape.object({result: Shape.boolValue()})]
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int8Value(42) },
                [Shape.object({result: Shape.int8Value()})]
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int16Value(1234) },
                [Shape.object({result: Shape.int16Value()})]
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) },
                [Shape.object({result: Shape.int32Value()})]
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("9223372036854775807")) },
                [Shape.object({result: Shape.int64Value()})]
            );

            expectSingleValueResult(results, new Int64Value(BigInt("9223372036854775807")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) },
                [Shape.object({result: Shape.int128Value()})]
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint8Value(255) },
                [Shape.object({result: Shape.uint8Value()})]
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) },
                [Shape.object({result: Shape.uint16Value()})]
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) },
                [Shape.object({result: Shape.uint32Value()})]
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("18446744073709551615")) },
                [Shape.object({result: Shape.uint64Value()})]
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("18446744073709551615")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) },
                [Shape.object({result: Shape.uint128Value()})]
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) },
                [Shape.object({result: Shape.float32Value()})]
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) },
                [Shape.object({result: Shape.float64Value()})]
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") },
                [Shape.object({result: Shape.decimalValue()})]
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") },
                [Shape.object({result: Shape.utf8Value()})]
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new BlobValue(data) },
                [Shape.object({result: Shape.blobValue()})]
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DateValue(date) },
                [Shape.object({result: Shape.dateValue()})]
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") },
                [Shape.object({result: Shape.timeValue()})]
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) },
                [Shape.object({result: Shape.dateTimeValue()})]
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") },
                [Shape.object({result: Shape.durationValue()})]
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) },
                [Shape.object({result: Shape.uuid4Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) },
                [Shape.object({result: Shape.uuid7Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) },
                [Shape.object({result: Shape.identityIdValue()})]
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') },
                []
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

    describe('query', () => {

        it('Bool', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new BoolValue(true) },
                [Shape.object({result: Shape.boolValue()})]
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int8Value(42) },
                [Shape.object({result: Shape.int8Value()})]
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int16Value(1234) },
                [Shape.object({result: Shape.int16Value()})]
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) },
                [Shape.object({result: Shape.int32Value()})]
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("9223372036854775807")) },
                [Shape.object({result: Shape.int64Value()})]
            );

            expectSingleValueResult(results, new Int64Value(BigInt("9223372036854775807")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) },
                [Shape.object({result: Shape.int128Value()})]
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint8Value(255) },
                [Shape.object({result: Shape.uint8Value()})]
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) },
                [Shape.object({result: Shape.uint16Value()})]
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) },
                [Shape.object({result: Shape.uint32Value()})]
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("18446744073709551615")) },
                [Shape.object({result: Shape.uint64Value()})]
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("18446744073709551615")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) },
                [Shape.object({result: Shape.uint128Value()})]
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) },
                [Shape.object({result: Shape.float32Value()})]
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) },
                [Shape.object({result: Shape.float64Value()})]
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") },
                [Shape.object({result: Shape.decimalValue()})]
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") },
                [Shape.object({result: Shape.utf8Value()})]
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new BlobValue(data) },
                [Shape.object({result: Shape.blobValue()})]
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DateValue(date) },
                [Shape.object({result: Shape.dateValue()})]
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") },
                [Shape.object({result: Shape.timeValue()})]
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) },
                [Shape.object({result: Shape.dateTimeValue()})]
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") },
                [Shape.object({result: Shape.durationValue()})]
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) },
                [Shape.object({result: Shape.uuid4Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) },
                [Shape.object({result: Shape.uuid7Value()})]
            );

            expectSingleValueResult(results, uuid.includes("550e8400") ? new Uuid4Value(uuid) : new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) },
                [Shape.object({result: Shape.identityIdValue()})]
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') },
                []
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

});