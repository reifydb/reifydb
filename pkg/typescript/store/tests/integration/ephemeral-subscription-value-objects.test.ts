// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {Shape} from '@reifydb/core';
import type {WsClient} from '@reifydb/client';
import {Store} from '../../src';
import {connect, namespace, waitFor} from './setup';
import {createTable, readSpec, rowsOf, tableName, waitForReady, waitForRows} from './ephemeral-subscription-helpers';

const ns = namespace('sub_vo');

describe.each(['results', 'rbcf'] as const)('subscription value object shapes (%s)', format => {
    let client: WsClient;
    let store: Store;

    beforeAll(async () => {
        client = await connect(format);
        await client.admin(`create namespace ${ns}`, null, []).catch(() => undefined);
        store = new Store(client);
    });

    afterAll(async () => {
        store.reset();
        await client.disconnect();
    });

    async function roundTrip(prefix: string, columns: string, shape: any, values: string): Promise<any> {
        const name = `${ns}::${tableName(`${prefix}_${format}`)}`;
        await createTable(client, name, columns);
        const rql = `from ${name}`;
        const release = store.ephemeralSubscribe(readSpec(shape, rql), null);
        await waitForReady(store, rql, shape);
        await client.command(`insert ${name} [${values}]`, null, []);
        await waitForRows(store, rql, shape, 1);
        const row = rowsOf(store, rql, shape)[0];
        release();
        return row;
    }

    describe('integer value objects', () => {
        it('Int32 arrives as a value object carrying its own type tag', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.int32Value()});
            const row = await roundTrip('vo_int32', 'id: int32, value: int32', shape, '{ id: 1, value: 42 }');
            expect(row.value.type).toBe('Int32');
            expect(row.value.value).toBe(42);
        });

        it('Int64 keeps full precision inside the value object', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.int64Value()});
            const row = await roundTrip('vo_int64', 'id: int32, value: int64', shape, '{ id: 1, value: 9007199254740993 }');
            expect(row.value.type).toBe('Int64');
            expect(row.value.value).toBe(9007199254740993n);
        });

        it('Uint32 and Uint64 arrive as their own value object types', async () => {
            const shape = Shape.object({id: Shape.int32(), u4: Shape.uint32Value(), u8: Shape.uint64Value()});
            const row = await roundTrip(
                'vo_uints',
                'id: int32, u4: uint32, u8: uint64',
                shape,
                '{ id: 1, u4: 4294967295, u8: 18446744073709551615 }'
            );
            expect(row.u4.type).toBe('Uint32');
            expect(row.u4.value).toBe(4294967295);
            expect(row.u8.type).toBe('Uint64');
            expect(row.u8.value).toBe(18446744073709551615n);
        });

        it('Int8 and Int16 arrive as their own value object types', async () => {
            const shape = Shape.object({id: Shape.int32(), i1: Shape.int8Value(), i2: Shape.int16Value()});
            const row = await roundTrip(
                'vo_small',
                'id: int32, i1: int8, i2: int16',
                shape,
                '{ id: 1, i1: -128, i2: 32767 }'
            );
            expect(row.i1.type).toBe('Int8');
            expect(row.i1.value).toBe(-128);
            expect(row.i2.type).toBe('Int16');
            expect(row.i2.value).toBe(32767);
        });
    });

    describe('float value objects', () => {
        it('Float32 and Float64 arrive as their own value object types', async () => {
            const shape = Shape.object({id: Shape.int32(), f4: Shape.float32Value(), f8: Shape.float64Value()});
            const row = await roundTrip(
                'vo_floats',
                'id: int32, f4: float32, f8: float64',
                shape,
                '{ id: 1, f4: 1.5, f8: 3.25 }'
            );
            expect(row.f4.type).toBe('Float32');
            expect(row.f4.value).toBeCloseTo(1.5, 5);
            expect(row.f8.type).toBe('Float64');
            expect(row.f8.value).toBeCloseTo(3.25, 10);
        });
    });

    describe('string and boolean value objects', () => {
        it('Utf8 arrives as a value object wrapping the string', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.utf8Value()});
            const row = await roundTrip('vo_utf8', 'id: int32, value: utf8', shape, "{ id: 1, value: 'hello' }");
            expect(row.value.type).toBe('Utf8');
            expect(row.value.value).toBe('hello');
        });

        it('Boolean arrives as a value object wrapping the boolean', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.boolValue()});
            const row = await roundTrip('vo_bool', 'id: int32, value: bool', shape, '{ id: 1, value: true }');
            expect(row.value.type).toBe('Bool');
            expect(row.value.value).toBe(true);
        });
    });

    describe('temporal and identifier value objects', () => {
        it('Date, Time, DateTime and Duration arrive as their own value object types', async () => {
            const shape = Shape.object({
                id: Shape.int32(),
                d: Shape.dateValue(),
                t: Shape.timeValue(),
                dt: Shape.dateTimeValue(),
                dur: Shape.durationValue(),
            });
            const row = await roundTrip(
                'vo_temporal',
                'id: int32, d: date, t: time, dt: datetime, dur: duration',
                shape,
                "{ id: 1, d: '2024-03-15', t: '12:30:45', dt: '2024-03-15T12:30:45Z', dur: 'PT1H' }"
            );
            expect(row.d.type).toBe('Date');
            expect(row.t.type).toBe('Time');
            expect(row.dt.type).toBe('DateTime');
            expect(row.dur.type).toBe('Duration');
        });

        it('Uuid4 and Uuid7 arrive as their own value object types', async () => {
            const shape = Shape.object({id: Shape.int32(), u4: Shape.uuid4Value(), u7: Shape.uuid7Value()});
            const row = await roundTrip(
                'vo_uuid',
                'id: int32, u4: uuid4, u7: uuid7',
                shape,
                "{ id: 1, u4: '550e8400-e29b-41d4-a716-446655440000', u7: '018f4e5a-0000-7000-8000-000000000000' }"
            );
            expect(row.u4.type).toBe('Uuid4');
            expect(row.u7.type).toBe('Uuid7');
        });

        it('Blob arrives as a value object', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.blobValue()});
            const row = await roundTrip(
                'vo_blob',
                'id: int32, value: blob',
                shape,
                "{ id: 1, value: cast('deadbeef', blob) }"
            );
            expect(row.value.type).toBe('Blob');
        });
    });

    describe('mixed and operations', () => {
        it('primitives and value objects can be mixed in one shape', async () => {
            const shape = Shape.object({id: Shape.int32(), plain: Shape.utf8(), wrapped: Shape.int32Value()});
            const row = await roundTrip(
                'vo_mixed',
                'id: int32, plain: utf8, wrapped: int32',
                shape,
                "{ id: 1, plain: 'text', wrapped: 5 }"
            );
            expect(typeof row.plain).toBe('string');
            expect(row.wrapped.type).toBe('Int32');
            expect(row.wrapped.value).toBe(5);
        });

        it('an UPDATE delivers a value object just as the INSERT did', async () => {
            const name = `${ns}::${tableName(`vo_upd_${format}`)}`;
            await createTable(client, name, 'id: int32, value: int32');
            const shape = Shape.object({id: Shape.int32(), value: Shape.int32Value()});
            const rql = `from ${name}`;
            const release = store.ephemeralSubscribe(readSpec(shape, rql), null);
            await waitForReady(store, rql, shape);

            await client.command(`insert ${name} [{ id: 1, value: 1 }]`, null, []);
            await waitForRows(store, rql, shape, 1);
            expect(rowsOf(store, rql, shape)[0].value.type).toBe('Int32');

            await client.command(`update ${name} { value: 99 } filter id == 1`, null, []);
            await waitFor(store, () => rowsOf(store, rql, shape)[0]?.value?.value === 99);
            expect(rowsOf(store, rql, shape)[0].value.type).toBe('Int32');
            release();
        });

        it('a batch of rows all arrive as value objects', async () => {
            const name = `${ns}::${tableName(`vo_batch_${format}`)}`;
            await createTable(client, name, 'id: int32, value: int32');
            const shape = Shape.object({id: Shape.int32(), value: Shape.int32Value()});
            const rql = `from ${name}`;
            const release = store.ephemeralSubscribe(readSpec(shape, rql), null);
            await waitForReady(store, rql, shape);

            const rows = Array.from({length: 20}, (_, i) => `{ id: ${i}, value: ${i * 2} }`).join(', ');
            await client.command(`insert ${name} [${rows}]`, null, []);
            await waitForRows(store, rql, shape, 20);
            const decoded = rowsOf(store, rql, shape);
            expect(decoded.every(row => row.value.type === 'Int32')).toBe(true);
            release();
        });
    });
});
