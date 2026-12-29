// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterEach, beforeAll, beforeEach, describe, expect, it} from "vitest";
import {waitForDatabase} from "../setup";
import {Client, JsonWsClient} from "../../../src";
import {expectSingleValueResult} from "./test-helper";
import {
    BoolValue, Int8Value, Int16Value, Int32Value, Int64Value, Int128Value,
    Uint8Value, Uint16Value, Uint32Value, Uint64Value, Uint128Value,
    Float32Value, Float64Value, DecimalValue, Utf8Value, BlobValue,
    DateValue, TimeValue, DateTimeValue, DurationValue,
    Uuid4Value, Uuid7Value, NoneValue, IdentityIdValue
} from "@reifydb/core";

describe('Named Parameters (Value)', () => {
    let wsClient: JsonWsClient;

    beforeAll(async () => {
        await waitForDatabase();
    }, 30000);

    beforeEach(async () => {
        try {
            wsClient = await Client.connectJsonWs(process.env.REIFYDB_WS_URL, {
                timeoutMs: 10000,
                token: process.env.REIFYDB_TOKEN,
            });
        } catch (error) {
            console.error('WebSocket connection failed:', error);
            throw error;
        }
    }, 15000);

    afterEach(async () => {
        if (wsClient) {
            try { wsClient.disconnect(); } catch (error) { console.error('Error during disconnect:', error); }
            wsClient = null;
        }
    });

    describe('admin', () => {

        it('Bool', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new BoolValue(true) }
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int8Value(42) }
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int16Value(1234) }
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) }
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("42")) }
            );

            expectSingleValueResult(results, new Int64Value(BigInt("42")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) }
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint8Value(255) }
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) }
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) }
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("255")) }
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("255")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) }
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) }
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) }
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") }
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") }
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new BlobValue(data) }
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DateValue(date) }
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") }
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) }
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") }
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) }
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.admin(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') }
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

    describe('command', () => {

        it('Bool', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new BoolValue(true) }
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int8Value(42) }
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int16Value(1234) }
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) }
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("42")) }
            );

            expectSingleValueResult(results, new Int64Value(BigInt("42")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) }
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint8Value(255) }
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) }
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) }
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("255")) }
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("255")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) }
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) }
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) }
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") }
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") }
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new BlobValue(data) }
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DateValue(date) }
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") }
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) }
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") }
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) }
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.command(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') }
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

    describe('query', () => {

        it('Bool', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new BoolValue(true) }
            );

            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int8Value(42) }
            );

            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int16Value(1234) }
            );

            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int32Value(12345678) }
            );

            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int64Value(BigInt("42")) }
            );

            expectSingleValueResult(results, new Int64Value(BigInt("42")));
        }, 1000);

        it('Int128', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Int128Value(BigInt("170141183460469231731687303715884105727")) }
            );

            expectSingleValueResult(results, new Int128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint8Value(255) }
            );

            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint16Value(65535) }
            );

            expectSingleValueResult(results, new Uint16Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint32Value(4294967295) }
            );

            expectSingleValueResult(results, new Uint32Value(4294967295));
        }, 1000);

        it('Uint64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint64Value(BigInt("255")) }
            );

            expectSingleValueResult(results, new Uint64Value(BigInt("255")));
        }, 1000);

        it('Uint128', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uint128Value(BigInt("340282366920938463463374607431768211455")) }
            );

            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Float32Value(3.14) }
            );

            expectSingleValueResult(results, new Float32Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Float64Value(3.141592653589793) }
            );

            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DecimalValue("123.456789") }
            );

            expectSingleValueResult(results, new DecimalValue("123.456789"));
        }, 1000);

        it('Utf8', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Utf8Value("Hello, World!") }
            );

            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new BlobValue(data) }
            );

            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DateValue(date) }
            );

            expectSingleValueResult(results, new DateValue(date));
        }, 1000);

        it('Time', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new TimeValue("14:30:00.123456789") }
            );

            expectSingleValueResult(results, new TimeValue("14:30:00.123456789"));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DateTimeValue(datetime) }
            );

            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new DurationValue("P1DT2H30M") }
            );

            expectSingleValueResult(results, new DurationValue("P1DT2H30M"));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uuid4Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new Uuid7Value(uuid) }
            );

            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new IdentityIdValue(identityId) }
            );

            expectSingleValueResult(results, new IdentityIdValue(identityId));
        }, 1000);

        it('None', async () => {
            const results = await wsClient.query(
                'MAP {result: $value}',
                { value: new NoneValue('Int32') }
            );

            expectSingleValueResult(results, new NoneValue('Int32'));
        }, 1000);

    });

});
