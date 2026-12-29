// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {beforeAll, describe, expect, it} from "vitest";
import {Reifydb} from "../../../src/index";
import type {Db} from "../../../src/db";
import {Shape} from "@reifydb/core";
import {
    expectSingleResult,
    expectSingleDateResult,
    expectSingleBlobResult,
} from "../../test-helper";

describe('Named Parameters (primitive)', () => {
    let db: Db;

    beforeAll(() => {
        db = Reifydb.memory().build();
    });

    describe('admin', () => {

        it('Bool', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: true },
                [Shape.object({result: Shape.bool()})]
            );

            expectSingleResult(results, true, 'boolean');
        });

        it('Int8', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 42 },
                [Shape.object({result: Shape.int8()})]
            );

            expectSingleResult(results, 42, 'number');
        });

        it('Int16', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 1234 },
                [Shape.object({result: Shape.int16()})]
            );

            expectSingleResult(results, 1234, 'number');
        });

        it('Int32', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 12345678 },
                [Shape.object({result: Shape.int32()})]
            );

            expectSingleResult(results, 12345678, 'number');
        });

        it('Int64', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: BigInt("9223372036854775807") },
                [Shape.object({result: Shape.int64()})]
            );

            expectSingleResult(results, BigInt("9223372036854775807"), 'bigint');
        });

        it('Int128', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: BigInt("170141183460469231731687303715884105727") },
                [Shape.object({result: Shape.int128()})]
            );

            expectSingleResult(results, BigInt("170141183460469231731687303715884105727"), 'bigint');
        });

        it('Uint8', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 255 },
                [Shape.object({result: Shape.uint8()})]
            );

            expectSingleResult(results, 255, 'number');
        });

        it('Uint16', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 65535 },
                [Shape.object({result: Shape.uint16()})]
            );

            expectSingleResult(results, 65535, 'number');
        });

        it('Uint32', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 4294967295 },
                [Shape.object({result: Shape.uint32()})]
            );

            expectSingleResult(results, BigInt(4294967295), 'bigint');
        });

        it('Uint64', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: BigInt("18446744073709551615") },
                [Shape.object({result: Shape.uint64()})]
            );

            expectSingleResult(results, BigInt("18446744073709551615"), 'bigint');
        });

        it('Uint128', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: BigInt("340282366920938463463374607431768211455") },
                [Shape.object({result: Shape.uint128()})]
            );

            expectSingleResult(results, BigInt("340282366920938463463374607431768211455"), 'bigint');
        });

        it('Float32', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 3.14 },
                [Shape.object({result: Shape.float32()})]
            );

            expectSingleResult(results, 3.14, 'number');
        });

        it('Float64', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: 3.141592653589793 },
                [Shape.object({result: Shape.float64()})]
            );

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 14);
            expect(typeof results[0][0].result).toBe('number');
        });

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: decimal },
                [Shape.object({result: Shape.decimal()})]
            );

            expectSingleResult(results, decimal, 'string');
        });

        it('Utf8', async () => {
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: "Hello, World!" },
                [Shape.object({result: Shape.utf8()})]
            );

            expectSingleResult(results, "Hello, World!", 'string');
        });

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: data },
                [Shape.object({result: Shape.blob()})]
            );

            expectSingleBlobResult(results, data);
        });

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: date },
                [Shape.object({result: Shape.date()})]
            );

            expectSingleDateResult(results, date);
        });

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: time },
                [Shape.object({result: Shape.time()})]
            );

            expectSingleDateResult(results, time);
        });

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: datetime },
                [Shape.object({result: Shape.datetime()})]
            );

            expectSingleDateResult(results, datetime);
        });

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: duration },
                [Shape.object({result: Shape.duration()})]
            );

            expectSingleResult(results, duration, 'string');
        });

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid4()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid7()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await db.adminRoot(
                'MAP {result: $value}',
                { value: identityId },
                [Shape.object({result: Shape.identityid()})]
            );

            expectSingleResult(results, identityId, 'string');
        });

    });

    describe('command', () => {

        it('Bool', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: true },
                [Shape.object({result: Shape.bool()})]
            );

            expectSingleResult(results, true, 'boolean');
        });

        it('Int8', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 42 },
                [Shape.object({result: Shape.int8()})]
            );

            expectSingleResult(results, 42, 'number');
        });

        it('Int16', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 1234 },
                [Shape.object({result: Shape.int16()})]
            );

            expectSingleResult(results, 1234, 'number');
        });

        it('Int32', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 12345678 },
                [Shape.object({result: Shape.int32()})]
            );

            expectSingleResult(results, 12345678, 'number');
        });

        it('Int64', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: BigInt("9223372036854775807") },
                [Shape.object({result: Shape.int64()})]
            );

            expectSingleResult(results, BigInt("9223372036854775807"), 'bigint');
        });

        it('Int128', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: BigInt("170141183460469231731687303715884105727") },
                [Shape.object({result: Shape.int128()})]
            );

            expectSingleResult(results, BigInt("170141183460469231731687303715884105727"), 'bigint');
        });

        it('Uint8', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 255 },
                [Shape.object({result: Shape.uint8()})]
            );

            expectSingleResult(results, 255, 'number');
        });

        it('Uint16', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 65535 },
                [Shape.object({result: Shape.uint16()})]
            );

            expectSingleResult(results, 65535, 'number');
        });

        it('Uint32', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 4294967295 },
                [Shape.object({result: Shape.uint32()})]
            );

            expectSingleResult(results, BigInt(4294967295), 'bigint');
        });

        it('Uint64', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: BigInt("18446744073709551615") },
                [Shape.object({result: Shape.uint64()})]
            );

            expectSingleResult(results, BigInt("18446744073709551615"), 'bigint');
        });

        it('Uint128', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: BigInt("340282366920938463463374607431768211455") },
                [Shape.object({result: Shape.uint128()})]
            );

            expectSingleResult(results, BigInt("340282366920938463463374607431768211455"), 'bigint');
        });

        it('Float32', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 3.14 },
                [Shape.object({result: Shape.float32()})]
            );

            expectSingleResult(results, 3.14, 'number');
        });

        it('Float64', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: 3.141592653589793 },
                [Shape.object({result: Shape.float64()})]
            );

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 14);
            expect(typeof results[0][0].result).toBe('number');
        });

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: decimal },
                [Shape.object({result: Shape.decimal()})]
            );

            expectSingleResult(results, decimal, 'string');
        });

        it('Utf8', async () => {
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: "Hello, World!" },
                [Shape.object({result: Shape.utf8()})]
            );

            expectSingleResult(results, "Hello, World!", 'string');
        });

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: data },
                [Shape.object({result: Shape.blob()})]
            );

            expectSingleBlobResult(results, data);
        });

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: date },
                [Shape.object({result: Shape.date()})]
            );

            expectSingleDateResult(results, date);
        });

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: time },
                [Shape.object({result: Shape.time()})]
            );

            expectSingleDateResult(results, time);
        });

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: datetime },
                [Shape.object({result: Shape.datetime()})]
            );

            expectSingleDateResult(results, datetime);
        });

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: duration },
                [Shape.object({result: Shape.duration()})]
            );

            expectSingleResult(results, duration, 'string');
        });

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid4()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid7()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await db.commandRoot(
                'MAP {result: $value}',
                { value: identityId },
                [Shape.object({result: Shape.identityid()})]
            );

            expectSingleResult(results, identityId, 'string');
        });

    });

    describe('query', () => {

        it('Bool', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: true },
                [Shape.object({result: Shape.bool()})]
            );

            expectSingleResult(results, true, 'boolean');
        });

        it('Int8', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 42 },
                [Shape.object({result: Shape.int8()})]
            );

            expectSingleResult(results, 42, 'number');
        });

        it('Int16', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 1234 },
                [Shape.object({result: Shape.int16()})]
            );

            expectSingleResult(results, 1234, 'number');
        });

        it('Int32', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 12345678 },
                [Shape.object({result: Shape.int32()})]
            );

            expectSingleResult(results, 12345678, 'number');
        });

        it('Int64', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: BigInt("9223372036854775807") },
                [Shape.object({result: Shape.int64()})]
            );

            expectSingleResult(results, BigInt("9223372036854775807"), 'bigint');
        });

        it('Int128', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: BigInt("170141183460469231731687303715884105727") },
                [Shape.object({result: Shape.int128()})]
            );

            expectSingleResult(results, BigInt("170141183460469231731687303715884105727"), 'bigint');
        });

        it('Uint8', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 255 },
                [Shape.object({result: Shape.uint8()})]
            );

            expectSingleResult(results, 255, 'number');
        });

        it('Uint16', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 65535 },
                [Shape.object({result: Shape.uint16()})]
            );

            expectSingleResult(results, 65535, 'number');
        });

        it('Uint32', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 4294967295 },
                [Shape.object({result: Shape.uint32()})]
            );

            expectSingleResult(results, BigInt(4294967295), 'bigint');
        });

        it('Uint64', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: BigInt("18446744073709551615") },
                [Shape.object({result: Shape.uint64()})]
            );

            expectSingleResult(results, BigInt("18446744073709551615"), 'bigint');
        });

        it('Uint128', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: BigInt("340282366920938463463374607431768211455") },
                [Shape.object({result: Shape.uint128()})]
            );

            expectSingleResult(results, BigInt("340282366920938463463374607431768211455"), 'bigint');
        });

        it('Float32', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 3.14 },
                [Shape.object({result: Shape.float32()})]
            );

            expectSingleResult(results, 3.14, 'number');
        });

        it('Float64', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: 3.141592653589793 },
                [Shape.object({result: Shape.float64()})]
            );

            expect(results).toHaveLength(1);
            expect(results[0]).toHaveLength(1);
            expect(results[0][0].result).toBeCloseTo(3.141592653589793, 14);
            expect(typeof results[0][0].result).toBe('number');
        });

        it('Decimal', async () => {
            const decimal = "123.456789";
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: decimal },
                [Shape.object({result: Shape.decimal()})]
            );

            expectSingleResult(results, decimal, 'string');
        });

        it('Utf8', async () => {
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: "Hello, World!" },
                [Shape.object({result: Shape.utf8()})]
            );

            expectSingleResult(results, "Hello, World!", 'string');
        });

        it('Blob', async () => {
            const data = new Uint8Array([1, 2, 3, 4, 5]);
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: data },
                [Shape.object({result: Shape.blob()})]
            );

            expectSingleBlobResult(results, data);
        });

        it('Date', async () => {
            const date = new Date('2024-03-15');
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: date },
                [Shape.object({result: Shape.date()})]
            );

            expectSingleDateResult(results, date);
        });

        it('Time', async () => {
            const time = new Date('1970-01-01T14:30:00.123Z');
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: time },
                [Shape.object({result: Shape.time()})]
            );

            expectSingleDateResult(results, time);
        });

        it('DateTime', async () => {
            const datetime = new Date('2024-03-15T14:30:00.123Z');
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: datetime },
                [Shape.object({result: Shape.datetime()})]
            );

            expectSingleDateResult(results, datetime);
        });

        it('Duration', async () => {
            const duration = "P1DT2H30M";
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: duration },
                [Shape.object({result: Shape.duration()})]
            );

            expectSingleResult(results, duration, 'string');
        });

        it('Uuid4', async () => {
            const uuid = "550e8400-e29b-41d4-a716-446655440000";
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid4()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('Uuid7', async () => {
            const uuid = "018fad5d-f37a-7c94-a716-446655440000";
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: uuid },
                [Shape.object({result: Shape.uuid7()})]
            );

            expectSingleResult(results, uuid, 'string');
        });

        it('IdentityId', async () => {
            const identityId = "018fad5d-f37a-7c94-a716-446655440001";
            const results = await db.queryRoot(
                'MAP {result: $value}',
                { value: identityId },
                [Shape.object({result: Shape.identityid()})]
            );

            expectSingleResult(results, identityId, 'string');
        });

    });

});
