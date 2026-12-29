// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// Generated from: value_types.tap.md

import {beforeAll, describe, expect, it} from 'vitest';
import {Client, HttpClient} from "../../../src";
import {Option, Shape} from "@reifydb/core";

describe('Value Types (HTTP)', () => {
    let client: HttpClient;

    beforeAll(async () => {
        client = Client.connectHttp(process.env.REIFYDB_HTTP_URL, {
            timeoutMs: 10000,
            token: process.env.REIFYDB_TOKEN
        });
    });

    it('bool_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_bool_values CASCADE; CREATE NAMESPACE vt_http_bool_values; CREATE TABLE vt_http_bool_values::t { id: int32, v: bool }; INSERT vt_http_bool_values::t [{ id: 1, v: true }, { id: 2, v: false }]; OUTPUT FROM vt_http_bool_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.bool()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: true}, {'#rownum': 2, id: 2, v: false}]);
    });

    it('int8_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_int8_bounds CASCADE; CREATE NAMESPACE vt_http_int8_bounds; CREATE TABLE vt_http_int8_bounds::t { id: int32, v: int8 }; INSERT vt_http_int8_bounds::t [{ id: 1, v: -128 }, { id: 2, v: 127 }]; OUTPUT FROM vt_http_int8_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.int8()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: -128}, {'#rownum': 2, id: 2, v: 127}]);
    });

    it('int16_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_int16_bounds CASCADE; CREATE NAMESPACE vt_http_int16_bounds; CREATE TABLE vt_http_int16_bounds::t { id: int32, v: int16 }; INSERT vt_http_int16_bounds::t [{ id: 1, v: -32768 }, { id: 2, v: 32767 }]; OUTPUT FROM vt_http_int16_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.int16()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: -32768}, {'#rownum': 2, id: 2, v: 32767}]);
    });

    it('int32_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_int32_bounds CASCADE; CREATE NAMESPACE vt_http_int32_bounds; CREATE TABLE vt_http_int32_bounds::t { id: int32, v: int32 }; INSERT vt_http_int32_bounds::t [{ id: 1, v: -2147483648 }, { id: 2, v: 2147483647 }]; OUTPUT FROM vt_http_int32_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.int32()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: -2147483648}, {'#rownum': 2, id: 2, v: 2147483647}]);
    });

    it('int64_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_int64_bounds CASCADE; CREATE NAMESPACE vt_http_int64_bounds; CREATE TABLE vt_http_int64_bounds::t { id: int32, v: int64 }; INSERT vt_http_int64_bounds::t [{ id: 1, v: -9223372036854775808 }, { id: 2, v: 9223372036854775807 }]; OUTPUT FROM vt_http_int64_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.int64()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: -9223372036854775808n}, {'#rownum': 2, id: 2, v: 9223372036854775807n}]);
    });

    it('int128_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_int128_bounds CASCADE; CREATE NAMESPACE vt_http_int128_bounds; CREATE TABLE vt_http_int128_bounds::t { id: int32, v: int128 }; INSERT vt_http_int128_bounds::t [{ id: 1, v: -170141183460469231731687303715884105728 }, { id: 2, v: 170141183460469231731687303715884105727 }]; OUTPUT FROM vt_http_int128_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.int128()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: -170141183460469231731687303715884105728n}, {'#rownum': 2, id: 2, v: 170141183460469231731687303715884105727n}]);
    });

    it('uint8_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uint8_bounds CASCADE; CREATE NAMESPACE vt_http_uint8_bounds; CREATE TABLE vt_http_uint8_bounds::t { id: int32, v: uint8 }; INSERT vt_http_uint8_bounds::t [{ id: 1, v: 0 }, { id: 2, v: 255 }]; OUTPUT FROM vt_http_uint8_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uint8()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0}, {'#rownum': 2, id: 2, v: 255}]);
    });

    it('uint16_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uint16_bounds CASCADE; CREATE NAMESPACE vt_http_uint16_bounds; CREATE TABLE vt_http_uint16_bounds::t { id: int32, v: uint16 }; INSERT vt_http_uint16_bounds::t [{ id: 1, v: 0 }, { id: 2, v: 65535 }]; OUTPUT FROM vt_http_uint16_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uint16()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0}, {'#rownum': 2, id: 2, v: 65535}]);
    });

    it('uint32_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uint32_bounds CASCADE; CREATE NAMESPACE vt_http_uint32_bounds; CREATE TABLE vt_http_uint32_bounds::t { id: int32, v: uint32 }; INSERT vt_http_uint32_bounds::t [{ id: 1, v: 0 }, { id: 2, v: 4294967295 }]; OUTPUT FROM vt_http_uint32_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uint32()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0}, {'#rownum': 2, id: 2, v: 4294967295}]);
    });

    it('uint64_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uint64_bounds CASCADE; CREATE NAMESPACE vt_http_uint64_bounds; CREATE TABLE vt_http_uint64_bounds::t { id: int32, v: uint64 }; INSERT vt_http_uint64_bounds::t [{ id: 1, v: 0 }, { id: 2, v: 18446744073709551615 }]; OUTPUT FROM vt_http_uint64_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uint64()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0n}, {'#rownum': 2, id: 2, v: 18446744073709551615n}]);
    });

    it('uint128_bounds', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uint128_bounds CASCADE; CREATE NAMESPACE vt_http_uint128_bounds; CREATE TABLE vt_http_uint128_bounds::t { id: int32, v: uint128 }; INSERT vt_http_uint128_bounds::t [{ id: 1, v: 0 }, { id: 2, v: 340282366920938463463374607431768211455 }]; OUTPUT FROM vt_http_uint128_bounds::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uint128()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0n}, {'#rownum': 2, id: 2, v: 340282366920938463463374607431768211455n}]);
    });

    it('float32_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_float32_values CASCADE; CREATE NAMESPACE vt_http_float32_values; CREATE TABLE vt_http_float32_values::t { id: int32, v: float32 }; INSERT vt_http_float32_values::t [{ id: 1, v: 1.5 }, { id: 2, v: -0.0 }, { id: 3, v: 0.000001 }, { id: 4, v: 300000000000000000000000000000000000000.0 }]; OUTPUT FROM vt_http_float32_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.float32()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 1.5}, {'#rownum': 2, id: 2, v: 0}, {'#rownum': 3, id: 3, v: Math.fround(0.000001)}, {'#rownum': 4, id: 4, v: Math.fround(3e38)}]);
    });

    it('float64_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_float64_values CASCADE; CREATE NAMESPACE vt_http_float64_values; CREATE TABLE vt_http_float64_values::t { id: int32, v: float64 }; INSERT vt_http_float64_values::t [{ id: 1, v: 0.5 }, { id: 2, v: -0.0 }, { id: 3, v: 0.000000000001 }, { id: 4, v: 1000000000000000000000.0 }]; OUTPUT FROM vt_http_float64_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.float64()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 0.5}, {'#rownum': 2, id: 2, v: 0}, {'#rownum': 3, id: 3, v: 1e-12}, {'#rownum': 4, id: 4, v: 1e21}]);
    });

    it('decimal_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_decimal_values CASCADE; CREATE NAMESPACE vt_http_decimal_values; CREATE TABLE vt_http_decimal_values::t { id: int32, v: decimal }; INSERT vt_http_decimal_values::t [{ id: 1, v: '12345678901234567890.123456789' }, { id: 2, v: '1.500' }, { id: 3, v: '-0.25' }]; OUTPUT FROM vt_http_decimal_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.decimal()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '12345678901234567890.1234567890'}, {'#rownum': 2, id: 2, v: '1.5000000000'}, {'#rownum': 3, id: 3, v: '-0.2500000000'}]);
    });

    it('decimal_declared_scale', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_decimal_declared_scale CASCADE; CREATE NAMESPACE vt_http_decimal_declared_scale; CREATE TABLE vt_http_decimal_declared_scale::t { id: int32, v: decimal(30, 3) }; INSERT vt_http_decimal_declared_scale::t [{ id: 1, v: '12345678901234567890.123' }, { id: 2, v: '1.500' }, { id: 3, v: '-0.25' }]; OUTPUT FROM vt_http_decimal_declared_scale::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.decimal()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '12345678901234567890.123'}, {'#rownum': 2, id: 2, v: '1.500'}, {'#rownum': 3, id: 3, v: '-0.250'}]);
    });

    it('utf8_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_utf8_values CASCADE; CREATE NAMESPACE vt_http_utf8_values; CREATE TABLE vt_http_utf8_values::t { id: int32, v: utf8 }; INSERT vt_http_utf8_values::t [{ id: 1, v: '' }, { id: 2, v: 'héllo wörld' }, { id: 3, v: '日本語' }]; OUTPUT FROM vt_http_utf8_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.utf8()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: ''}, {'#rownum': 2, id: 2, v: 'héllo wörld'}, {'#rownum': 3, id: 3, v: '日本語'}]);
    });

    it('blob_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_blob_values CASCADE; CREATE NAMESPACE vt_http_blob_values; CREATE TABLE vt_http_blob_values::t { id: int32, v: blob }; INSERT vt_http_blob_values::t [{ id: 1, v: blob::hex('') }, { id: 2, v: blob::hex('00ff10') }]; OUTPUT FROM vt_http_blob_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.blob()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: new Uint8Array([])}, {'#rownum': 2, id: 2, v: new Uint8Array([0x00, 0xff, 0x10])}]);
    });

    it('date_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_date_values CASCADE; CREATE NAMESPACE vt_http_date_values; CREATE TABLE vt_http_date_values::t { id: int32, v: date }; INSERT vt_http_date_values::t [{ id: 1, v: '2024-02-29' }, { id: 2, v: '1970-01-01' }]; OUTPUT FROM vt_http_date_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.date()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: new Date('2024-02-29T00:00:00.000Z')}, {'#rownum': 2, id: 2, v: new Date('1970-01-01T00:00:00.000Z')}]);
    });

    it('time_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_time_values CASCADE; CREATE NAMESPACE vt_http_time_values; CREATE TABLE vt_http_time_values::t { id: int32, v: time }; INSERT vt_http_time_values::t [{ id: 1, v: '00:00:00' }, { id: 2, v: '23:59:59.999999999' }]; OUTPUT FROM vt_http_time_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.time()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '00:00:00.000000000'}, {'#rownum': 2, id: 2, v: '23:59:59.999999999'}]);
    });

    it('datetime_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_datetime_values CASCADE; CREATE NAMESPACE vt_http_datetime_values; CREATE TABLE vt_http_datetime_values::t { id: int32, v: datetime }; INSERT vt_http_datetime_values::t [{ id: 1, v: '2024-02-29T12:34:56.789Z' }, { id: 2, v: '1970-01-01T00:00:00Z' }]; OUTPUT FROM vt_http_datetime_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.datetime()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: new Date('2024-02-29T12:34:56.789Z')}, {'#rownum': 2, id: 2, v: new Date('1970-01-01T00:00:00.000Z')}]);
    });

    it('duration_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_duration_values CASCADE; CREATE NAMESPACE vt_http_duration_values; CREATE TABLE vt_http_duration_values::t { id: int32, v: duration }; INSERT vt_http_duration_values::t [{ id: 1, v: '1d2h30m' }, { id: 2, v: '0s' }]; OUTPUT FROM vt_http_duration_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.duration()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '1d2h30m'}, {'#rownum': 2, id: 2, v: '0s'}]);
    });

    it('uuid4_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uuid4_values CASCADE; CREATE NAMESPACE vt_http_uuid4_values; CREATE TABLE vt_http_uuid4_values::t { id: int32, v: uuid4 }; INSERT vt_http_uuid4_values::t [{ id: 1, v: '550e8400-e29b-41d4-a716-446655440000' }]; OUTPUT FROM vt_http_uuid4_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uuid4()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '550e8400-e29b-41d4-a716-446655440000'}]);
    });

    it('uuid7_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_uuid7_values CASCADE; CREATE NAMESPACE vt_http_uuid7_values; CREATE TABLE vt_http_uuid7_values::t { id: int32, v: uuid7 }; INSERT vt_http_uuid7_values::t [{ id: 1, v: '018fad5d-f37a-7c94-a716-446655440000' }]; OUTPUT FROM vt_http_uuid7_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.uuid7()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '018fad5d-f37a-7c94-a716-446655440000'}]);
    });

    it('identityid_values', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_identityid_values CASCADE; CREATE NAMESPACE vt_http_identityid_values; CREATE TABLE vt_http_identityid_values::t { id: int32, v: identityid }; INSERT vt_http_identityid_values::t [{ id: 1, v: '018fad5d-f37a-7c94-a716-446655440001' }]; OUTPUT FROM vt_http_identityid_values::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.identityid()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: '018fad5d-f37a-7c94-a716-446655440001'}]);
    });

    it('option_int32_none', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_option_int32_none CASCADE; CREATE NAMESPACE vt_http_option_int32_none; CREATE TABLE vt_http_option_int32_none::t { id: int32, v: Option(int32) }; INSERT vt_http_option_int32_none::t [{ id: 1, v: 7 }, { id: 2, v: none }]; OUTPUT FROM vt_http_option_int32_none::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.option(Shape.int32())})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: Option.some(7)}, {'#rownum': 2, id: 2, v: Option.none('Int32')}]);
    });

    it('option_utf8_none', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_option_utf8_none CASCADE; CREATE NAMESPACE vt_http_option_utf8_none; CREATE TABLE vt_http_option_utf8_none::t { id: int32, v: Option(utf8) }; INSERT vt_http_option_utf8_none::t [{ id: 1, v: none }, { id: 2, v: 'x' }]; OUTPUT FROM vt_http_option_utf8_none::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.option(Shape.utf8())})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: Option.none('Utf8')}, {'#rownum': 2, id: 2, v: Option.some('x')}]);
    });

    it('all_types', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_all_types CASCADE; CREATE NAMESPACE vt_http_all_types; CREATE TABLE vt_http_all_types::t { id: int32, cbool: bool, cint1: int8, cint2: int16, cint4: int32, cint8: int64, cint16: int128, cuint1: uint8, cuint2: uint16, cuint4: uint32, cuint8: uint64, cuint16: uint128, cfloat4: float32, cfloat8: float64, cdecimal: decimal, cdecimalscaled: decimal(30, 3), cutf8: utf8, cblob: blob, cdate: date, ctime: time, cdatetime: datetime, cduration: duration, cuuid4: uuid4, cuuid7: uuid7, cidentityid: identityid, coptint4: Option(int32), coptutf8: Option(utf8) }; INSERT vt_http_all_types::t [{ id: 1, cbool: true, cint1: -128, cint2: -32768, cint4: -2147483648, cint8: -9223372036854775808, cint16: -170141183460469231731687303715884105728, cuint1: 0, cuint2: 0, cuint4: 0, cuint8: 0, cuint16: 0, cfloat4: 1.5, cfloat8: 0.5, cdecimal: '12345678901234567890.123456789', cdecimalscaled: '12345678901234567890.123', cutf8: '', cblob: blob::hex(''), cdate: '2024-02-29', ctime: '00:00:00', cdatetime: '2024-02-29T12:34:56.789Z', cduration: '1d2h30m', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: 7, coptutf8: none }, { id: 2, cbool: false, cint1: 127, cint2: 32767, cint4: 2147483647, cint8: 9223372036854775807, cint16: 170141183460469231731687303715884105727, cuint1: 255, cuint2: 65535, cuint4: 4294967295, cuint8: 18446744073709551615, cuint16: 340282366920938463463374607431768211455, cfloat4: -0.0, cfloat8: -0.0, cdecimal: '1.500', cdecimalscaled: '1.500', cutf8: 'héllo wörld', cblob: blob::hex('00ff10'), cdate: '1970-01-01', ctime: '23:59:59.999999999', cdatetime: '1970-01-01T00:00:00Z', cduration: '0s', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: none, coptutf8: 'x' }, { id: 3, cbool: true, cint1: -128, cint2: -32768, cint4: -2147483648, cint8: -9223372036854775808, cint16: -170141183460469231731687303715884105728, cuint1: 0, cuint2: 0, cuint4: 0, cuint8: 0, cuint16: 0, cfloat4: 0.000001, cfloat8: 0.000000000001, cdecimal: '-0.25', cdecimalscaled: '-0.25', cutf8: '日本語', cblob: blob::hex(''), cdate: '2024-02-29', ctime: '00:00:00', cdatetime: '2024-02-29T12:34:56.789Z', cduration: '1d2h30m', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: 7, coptutf8: none }]; OUTPUT FROM vt_http_all_types::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), cbool: Shape.bool(), cint1: Shape.int8(), cint2: Shape.int16(), cint4: Shape.int32(), cint8: Shape.int64(), cint16: Shape.int128(), cuint1: Shape.uint8(), cuint2: Shape.uint16(), cuint4: Shape.uint32(), cuint8: Shape.uint64(), cuint16: Shape.uint128(), cfloat4: Shape.float32(), cfloat8: Shape.float64(), cdecimal: Shape.decimal(), cdecimalscaled: Shape.decimal(), cutf8: Shape.utf8(), cblob: Shape.blob(), cdate: Shape.date(), ctime: Shape.time(), cdatetime: Shape.datetime(), cduration: Shape.duration(), cuuid4: Shape.uuid4(), cuuid7: Shape.uuid7(), cidentityid: Shape.identityid(), coptint4: Shape.option(Shape.int32()), coptutf8: Shape.option(Shape.utf8())})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, cbool: true, cint1: -128, cint2: -32768, cint4: -2147483648, cint8: -9223372036854775808n, cint16: -170141183460469231731687303715884105728n, cuint1: 0, cuint2: 0, cuint4: 0, cuint8: 0n, cuint16: 0n, cfloat4: 1.5, cfloat8: 0.5, cdecimal: '12345678901234567890.1234567890', cdecimalscaled: '12345678901234567890.123', cutf8: '', cblob: new Uint8Array([]), cdate: new Date('2024-02-29T00:00:00.000Z'), ctime: '00:00:00.000000000', cdatetime: new Date('2024-02-29T12:34:56.789Z'), cduration: '1d2h30m', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: Option.some(7), coptutf8: Option.none('Utf8')}, {'#rownum': 2, id: 2, cbool: false, cint1: 127, cint2: 32767, cint4: 2147483647, cint8: 9223372036854775807n, cint16: 170141183460469231731687303715884105727n, cuint1: 255, cuint2: 65535, cuint4: 4294967295, cuint8: 18446744073709551615n, cuint16: 340282366920938463463374607431768211455n, cfloat4: 0, cfloat8: 0, cdecimal: '1.5000000000', cdecimalscaled: '1.500', cutf8: 'héllo wörld', cblob: new Uint8Array([0x00, 0xff, 0x10]), cdate: new Date('1970-01-01T00:00:00.000Z'), ctime: '23:59:59.999999999', cdatetime: new Date('1970-01-01T00:00:00.000Z'), cduration: '0s', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: Option.none('Int32'), coptutf8: Option.some('x')}, {'#rownum': 3, id: 3, cbool: true, cint1: -128, cint2: -32768, cint4: -2147483648, cint8: -9223372036854775808n, cint16: -170141183460469231731687303715884105728n, cuint1: 0, cuint2: 0, cuint4: 0, cuint8: 0n, cuint16: 0n, cfloat4: Math.fround(0.000001), cfloat8: 1e-12, cdecimal: '-0.2500000000', cdecimalscaled: '-0.250', cutf8: '日本語', cblob: new Uint8Array([]), cdate: new Date('2024-02-29T00:00:00.000Z'), ctime: '00:00:00.000000000', cdatetime: new Date('2024-02-29T12:34:56.789Z'), cduration: '1d2h30m', cuuid4: '550e8400-e29b-41d4-a716-446655440000', cuuid7: '018fad5d-f37a-7c94-a716-446655440000', cidentityid: '018fad5d-f37a-7c94-a716-446655440001', coptint4: Option.some(7), coptutf8: Option.none('Utf8')}]);
    });

    it('enum_unit_variants', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_enum_unit_variants CASCADE; CREATE NAMESPACE vt_http_enum_unit_variants; CREATE ENUM vt_http_enum_unit_variants::status { Todo, Doing, Done }; CREATE TABLE vt_http_enum_unit_variants::t { id: int32, v: vt_http_enum_unit_variants::status }; INSERT vt_http_enum_unit_variants::t [{ id: 1, v: 'todo' }, { id: 2, v: 'doing' }, { id: 3, v: 'done' }, { id: 4, v: 'todo' }]; OUTPUT FROM vt_http_enum_unit_variants::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.utf8()})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 'todo'}, {'#rownum': 2, id: 2, v: 'doing'}, {'#rownum': 3, id: 3, v: 'done'}, {'#rownum': 4, id: 4, v: 'todo'}]);
    });

    it('enum_unit_optional', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_enum_unit_optional CASCADE; CREATE NAMESPACE vt_http_enum_unit_optional; CREATE ENUM vt_http_enum_unit_optional::status { Todo, Doing, Done }; CREATE TABLE vt_http_enum_unit_optional::t { id: int32, v: Option(vt_http_enum_unit_optional::status) }; INSERT vt_http_enum_unit_optional::t [{ id: 1, v: 'doing' }, { id: 2, v: none }, { id: 3, v: 'done' }]; OUTPUT FROM vt_http_enum_unit_optional::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.option(Shape.utf8())})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: Option.some('doing')}, {'#rownum': 2, id: 2, v: Option.none({Enum: 'vt_http_enum_unit_optional::status'})}, {'#rownum': 3, id: 3, v: Option.some('done')}]);
    });

    it('enum_with_fields', async () => {
        const results = await client.admin(
            "DROP NAMESPACE IF EXISTS vt_http_enum_with_fields CASCADE; CREATE NAMESPACE vt_http_enum_with_fields; CREATE ENUM vt_http_enum_with_fields::shape { Point, Circle { radius: float64 }, Rect { w: float64, h: float64 } }; CREATE TABLE vt_http_enum_with_fields::t { id: int32, v: vt_http_enum_with_fields::shape }; INSERT vt_http_enum_with_fields::t [{ id: 1, v: 'point' }, { id: 2, v: 'circle', v_circle_radius: 1.5 }, { id: 3, v: 'rect', v_rect_w: 2.0, v_rect_h: 3.0 }]; OUTPUT FROM vt_http_enum_with_fields::t SORT { id: asc }",
            null,
            [Shape.object({id: Shape.int32(), v: Shape.utf8(), v_circle_radius: Shape.option(Shape.float64()), v_rect_w: Shape.option(Shape.float64()), v_rect_h: Shape.option(Shape.float64())})]
        );
        expect(results).toHaveLength(1);
        expect(results[0]).toEqual([{'#rownum': 1, id: 1, v: 'point', v_circle_radius: Option.none('Float64'), v_rect_w: Option.none('Float64'), v_rect_h: Option.none('Float64')}, {'#rownum': 2, id: 2, v: 'circle', v_circle_radius: Option.some(1.5), v_rect_w: Option.none('Float64'), v_rect_h: Option.none('Float64')}, {'#rownum': 3, id: 3, v: 'rect', v_circle_radius: Option.none('Float64'), v_rect_w: Option.some(2), v_rect_h: Option.some(3)}]);
    });
});
