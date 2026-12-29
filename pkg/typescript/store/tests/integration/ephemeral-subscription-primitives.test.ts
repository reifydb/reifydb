// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {afterAll, beforeAll, describe, expect, it} from 'vitest';
import {Shape} from '@reifydb/core';
import type {WsClient} from '@reifydb/client';
import {Store} from '../../src';
import {connect, namespace, waitFor} from './setup';
import {createTable, readSpec, rowsOf, tableName, waitForReady, waitForRows} from './ephemeral-subscription-helpers';

const ns = namespace('sub_prim');

describe.each(['results', 'rbcf'] as const)('subscription primitive shapes (%s)', format => {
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

    // EphemeralSubscribes, writes one row, and hands back the row as the shape decoded it.
    async function roundTrip<S extends Parameters<typeof Shape.object>[0]>(
        prefix: string,
        columns: string,
        shape: ReturnType<typeof Shape.object>,
        values: string
    ): Promise<any> {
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

    describe('number types', () => {
        it('Int32 arrives as a number', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.int32()});
            const row = await roundTrip('int32', 'id: int32, value: int32', shape, '{ id: 1, value: 42 }');
            expect(typeof row.value).toBe('number');
            expect(row.value).toBe(42);
        });

        it('Int64 arrives as a bigint, so values past 2^53 are not silently rounded', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.int64()});
            const row = await roundTrip('int64', 'id: int32, value: int64', shape, '{ id: 1, value: 9007199254740993 }');
            expect(typeof row.value).toBe('bigint');
            expect(row.value).toBe(9007199254740993n);
        });

        it('Int8 and Int16 arrive as numbers at their bounds', async () => {
            const shape = Shape.object({id: Shape.int32(), small: Shape.int8(), medium: Shape.int16()});
            const row = await roundTrip(
                'int12',
                'id: int32, small: int8, medium: int16',
                shape,
                '{ id: 1, small: -128, medium: 32767 }'
            );
            expect(row.small).toBe(-128);
            expect(row.medium).toBe(32767);
        });

        it('Float32 and Float64 arrive as numbers', async () => {
            const shape = Shape.object({id: Shape.int32(), f4: Shape.float32(), f8: Shape.float64()});
            const row = await roundTrip(
                'floats',
                'id: int32, f4: float32, f8: float64',
                shape,
                '{ id: 1, f4: 1.5, f8: 3.25 }'
            );
            expect(typeof row.f4).toBe('number');
            expect(row.f4).toBeCloseTo(1.5, 5);
            expect(row.f8).toBeCloseTo(3.25, 10);
        });

        it('Uint32 and Uint64 arrive with their unsigned range intact', async () => {
            const shape = Shape.object({id: Shape.int32(), u4: Shape.uint32(), u8: Shape.uint64()});
            const row = await roundTrip(
                'uints',
                'id: int32, u4: uint32, u8: uint64',
                shape,
                '{ id: 1, u4: 4294967295, u8: 18446744073709551615 }'
            );
            expect(row.u4).toBe(4294967295);
            expect(row.u8).toBe(18446744073709551615n);
        });
    });

    describe('string and boolean types', () => {
        it('Utf8 arrives as a string', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.utf8()});
            const row = await roundTrip('utf8', 'id: int32, value: utf8', shape, "{ id: 1, value: 'hello' }");
            expect(typeof row.value).toBe('string');
            expect(row.value).toBe('hello');
        });

        it('a unicode string survives the diff path byte for byte', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.utf8()});
            const row = await roundTrip('unicode', 'id: int32, value: utf8', shape, "{ id: 1, value: 'héllo 世界 🚀' }");
            expect(row.value).toBe('héllo 世界 🚀');
        });

        it('an empty string stays an empty string and does not become a none', async () => {
            const shape = Shape.object({id: Shape.int32(), value: Shape.utf8()});
            const row = await roundTrip('emptystr', 'id: int32, value: utf8', shape, "{ id: 1, value: '' }");
            expect(row.value).toBe('');
        });

        it('Boolean arrives as a boolean', async () => {
            const shape = Shape.object({id: Shape.int32(), yes: Shape.bool(), no: Shape.bool()});
            const row = await roundTrip(
                'bool',
                'id: int32, yes: bool, no: bool',
                shape,
                '{ id: 1, yes: true, no: false }'
            );
            expect(row.yes).toBe(true);
            expect(row.no).toBe(false);
        });
    });

    describe('mixed objects', () => {
        it('a row of mixed primitive types decodes every column to its own type', async () => {
            const shape = Shape.object({
                id: Shape.int32(),
                name: Shape.utf8(),
                score: Shape.float64(),
                active: Shape.bool(),
                big: Shape.int64(),
            });
            const row = await roundTrip(
                'mixed',
                'id: int32, name: utf8, score: float64, active: bool, big: int64',
                shape,
                "{ id: 7, name: 'seven', score: 1.5, active: true, big: 900719925474099 }"
            );
            expect(row).toEqual({id: 7, name: 'seven', score: 1.5, active: true, big: 900719925474099n});
        });
    });

    describe('transformations across operations', () => {
        it('an UPDATE decodes through the shape the same way an INSERT does', async () => {
            const name = `${ns}::${tableName(`upd_${format}`)}`;
            await createTable(client, name, 'id: int32, value: int64');
            const shape = Shape.object({id: Shape.int32(), value: Shape.int64()});
            const rql = `from ${name}`;
            const release = store.ephemeralSubscribe(readSpec(shape, rql), null);
            await waitForReady(store, rql, shape);

            await client.command(`insert ${name} [{ id: 1, value: 1 }]`, null, []);
            await waitForRows(store, rql, shape, 1);
            expect(rowsOf(store, rql, shape)[0].value).toBe(1n);

            await client.command(`update ${name} { value: 9007199254740993 } filter id == 1`, null, []);
            await waitFor(store, () => rowsOf(store, rql, shape)[0]?.value === 9007199254740993n);
            const updated = rowsOf(store, rql, shape)[0];
            expect(typeof updated.value).toBe('bigint');
            release();
        });

        it('types stay consistent across a long run of operations', async () => {
            const name = `${ns}::${tableName(`consistent_${format}`)}`;
            await createTable(client, name, 'id: int32, value: float64');
            const shape = Shape.object({id: Shape.int32(), value: Shape.float64()});
            const rql = `from ${name}`;
            const release = store.ephemeralSubscribe(readSpec(shape, rql), null);
            await waitForReady(store, rql, shape);

            for (let i = 1; i <= 5; i++) {
                await client.command(`insert ${name} [{ id: ${i}, value: ${i}.5 }]`, null, []);
            }
            await waitForRows(store, rql, shape, 5);
            for (const row of rowsOf(store, rql, shape)) {
                expect(typeof row.id).toBe('number');
                expect(typeof row.value).toBe('number');
            }
            release();
        });

        it('a large batch keeps every row correctly typed', async () => {
            const name = `${ns}::${tableName(`large_${format}`)}`;
            await createTable(client, name, 'id: int32, value: utf8');
            const shape = Shape.object({id: Shape.int32(), value: Shape.utf8()});
            const spec = readSpec(shape, `from ${name}`).options({config: {maxRows: 100}});
            const release = store.ephemeralSubscribe(spec, null);
            await waitFor(store, () => store.getEntry(spec, null).status === 'ready');

            const rows = Array.from({length: 100}, (_, i) => `{ id: ${i}, value: 'v${i}' }`).join(', ');
            await client.command(`insert ${name} [${rows}]`, null, []);
            await waitFor(store, () => store.getEntry(spec, null).data.length === 100);
            const decoded = store.getEntry(spec, null).data;
            expect(decoded).toHaveLength(100);
            expect(decoded.every(row => typeof row.id === 'number' && typeof row.value === 'string')).toBe(true);
            release();
        });
    });
});
