// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {beforeAll, describe, expect, it} from "vitest";
import {Client, JsonHttpClient} from "../../../src";
import {
    BoolValue, Int8Value, Int16Value, Int32Value, Int64Value,
    Uint8Value, Uint128Value,
    Float64Value, Utf8Value, BlobValue,
    DateTimeValue, Uuid4Value, Uuid7Value
} from "@reifydb/core";
import {expectSingleValueResult} from "./test-helper";

describe('Named Parameters (primitive)', () => {
    let httpClient: JsonHttpClient;

    beforeAll(async () => {
        httpClient = Client.connectJsonHttp(process.env.REIFYDB_HTTP_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN,
        });
    });

    describe('admin', () => {

        it('Bool', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: true });
            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 42 });
            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 1234 });
            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 12345678 });
            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: BigInt("42") });
            expectSingleValueResult(results, new Uint8Value(42));
        }, 1000);

        it('Int128', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: BigInt("170141183460469231731687303715884105727") });
            expectSingleValueResult(results, new Uint128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 255 });
            expectSingleValueResult(results, new Int16Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 65535 });
            expectSingleValueResult(results, new Int32Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 4294967295 });
            expectSingleValueResult(results, new Int64Value(BigInt("4294967295")));
        }, 1000);

        it('Uint64', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: BigInt("255") });
            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint128', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: BigInt("340282366920938463463374607431768211455") });
            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 3.14 });
            expectSingleValueResult(results, new Float64Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: 3.141592653589793 });
            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await httpClient.admin('MAP {result: $value}', { value: decimal });
            expectSingleValueResult(results, new Utf8Value(decimal));
        }, 1000);

        it('Utf8', async () => {
            const results = await httpClient.admin('MAP {result: $value}', { value: "Hello, World!" });
            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await httpClient.admin('MAP {result: $value}', { value: data });
            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await httpClient.admin('MAP {result: $value}', { value: date });
            expectSingleValueResult(results, new DateTimeValue(date));
        }, 1000);

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await httpClient.admin('MAP {result: $value}', { value: time });
            expectSingleValueResult(results, new DateTimeValue(time));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await httpClient.admin('MAP {result: $value}', { value: datetime });
            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await httpClient.admin('MAP {result: $value}', { value: duration });
            expectSingleValueResult(results, new Utf8Value(duration));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await httpClient.admin('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await httpClient.admin('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await httpClient.admin('MAP {result: $value}', { value: identityId });
            expectSingleValueResult(results, new Uuid7Value(identityId));
        }, 1000);

    });

    describe('command', () => {

        it('Bool', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: true });
            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 42 });
            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 1234 });
            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 12345678 });
            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: BigInt("42") });
            expectSingleValueResult(results, new Uint8Value(42));
        }, 1000);

        it('Int128', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: BigInt("170141183460469231731687303715884105727") });
            expectSingleValueResult(results, new Uint128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 255 });
            expectSingleValueResult(results, new Int16Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 65535 });
            expectSingleValueResult(results, new Int32Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 4294967295 });
            expectSingleValueResult(results, new Int64Value(BigInt("4294967295")));
        }, 1000);

        it('Uint64', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: BigInt("255") });
            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint128', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: BigInt("340282366920938463463374607431768211455") });
            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 3.14 });
            expectSingleValueResult(results, new Float64Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: 3.141592653589793 });
            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await httpClient.command('MAP {result: $value}', { value: decimal });
            expectSingleValueResult(results, new Utf8Value(decimal));
        }, 1000);

        it('Utf8', async () => {
            const results = await httpClient.command('MAP {result: $value}', { value: "Hello, World!" });
            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await httpClient.command('MAP {result: $value}', { value: data });
            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await httpClient.command('MAP {result: $value}', { value: date });
            expectSingleValueResult(results, new DateTimeValue(date));
        }, 1000);

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await httpClient.command('MAP {result: $value}', { value: time });
            expectSingleValueResult(results, new DateTimeValue(time));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await httpClient.command('MAP {result: $value}', { value: datetime });
            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await httpClient.command('MAP {result: $value}', { value: duration });
            expectSingleValueResult(results, new Utf8Value(duration));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await httpClient.command('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await httpClient.command('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await httpClient.command('MAP {result: $value}', { value: identityId });
            expectSingleValueResult(results, new Uuid7Value(identityId));
        }, 1000);

    });

    describe('query', () => {

        it('Bool', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: true });
            expectSingleValueResult(results, new BoolValue(true));
        }, 1000);

        it('Int8', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 42 });
            expectSingleValueResult(results, new Int8Value(42));
        }, 1000);

        it('Int16', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 1234 });
            expectSingleValueResult(results, new Int16Value(1234));
        }, 1000);

        it('Int32', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 12345678 });
            expectSingleValueResult(results, new Int32Value(12345678));
        }, 1000);

        it('Int64', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: BigInt("42") });
            expectSingleValueResult(results, new Uint8Value(42));
        }, 1000);

        it('Int128', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: BigInt("170141183460469231731687303715884105727") });
            expectSingleValueResult(results, new Uint128Value(BigInt("170141183460469231731687303715884105727")));
        }, 1000);

        it('Uint8', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 255 });
            expectSingleValueResult(results, new Int16Value(255));
        }, 1000);

        it('Uint16', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 65535 });
            expectSingleValueResult(results, new Int32Value(65535));
        }, 1000);

        it('Uint32', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 4294967295 });
            expectSingleValueResult(results, new Int64Value(BigInt("4294967295")));
        }, 1000);

        it('Uint64', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: BigInt("255") });
            expectSingleValueResult(results, new Uint8Value(255));
        }, 1000);

        it('Uint128', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: BigInt("340282366920938463463374607431768211455") });
            expectSingleValueResult(results, new Uint128Value(BigInt("340282366920938463463374607431768211455")));
        }, 1000);

        it('Float32', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 3.14 });
            expectSingleValueResult(results, new Float64Value(3.14));
        }, 1000);

        it('Float64', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: 3.141592653589793 });
            expectSingleValueResult(results, new Float64Value(3.141592653589793));
        }, 1000);

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await httpClient.query('MAP {result: $value}', { value: decimal });
            expectSingleValueResult(results, new Utf8Value(decimal));
        }, 1000);

        it('Utf8', async () => {
            const results = await httpClient.query('MAP {result: $value}', { value: "Hello, World!" });
            expectSingleValueResult(results, new Utf8Value("Hello, World!"));
        }, 1000);

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await httpClient.query('MAP {result: $value}', { value: data });
            expectSingleValueResult(results, new BlobValue(data));
        }, 1000);

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await httpClient.query('MAP {result: $value}', { value: date });
            expectSingleValueResult(results, new DateTimeValue(date));
        }, 1000);

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await httpClient.query('MAP {result: $value}', { value: time });
            expectSingleValueResult(results, new DateTimeValue(time));
        }, 1000);

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await httpClient.query('MAP {result: $value}', { value: datetime });
            expectSingleValueResult(results, new DateTimeValue(datetime));
        }, 1000);

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await httpClient.query('MAP {result: $value}', { value: duration });
            expectSingleValueResult(results, new Utf8Value(duration));
        }, 1000);

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await httpClient.query('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid4Value(uuid));
        }, 1000);

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await httpClient.query('MAP {result: $value}', { value: uuid });
            expectSingleValueResult(results, new Uuid7Value(uuid));
        }, 1000);

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await httpClient.query('MAP {result: $value}', { value: identityId });
            expectSingleValueResult(results, new Uuid7Value(identityId));
        }, 1000);

    });

});
