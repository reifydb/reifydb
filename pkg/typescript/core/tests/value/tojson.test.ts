// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { describe, expect, it } from 'vitest';
import {
    BlobValue,
    BoolValue,
    DateValue,
    DateTimeValue,
    DecimalValue,
    DurationValue,
    Float32Value,
    Float64Value,
    IdentityIdValue,
    Int8Value,
    Int16Value,
    Int32Value,
    Int64Value,
    Int128Value,
    NoneValue,
    TimeValue,
    Uint8Value,
    Uint16Value,
    Uint32Value,
    Uint64Value,
    Uint128Value,
    Utf8Value,
    Uuid4Value,
    Uuid7Value,
} from '../../src';

describe('toJSON', () => {
    describe('numeric types serialize as strings', () => {
        it('Int8Value', () => {
            expect(new Int8Value(42).toJSON()).toBe('42');
            expect(new Int8Value(-128).toJSON()).toBe('-128');
            expect(new Int8Value(0).toJSON()).toBe('0');
        });

        it('Int16Value', () => {
            expect(new Int16Value(1234).toJSON()).toBe('1234');
            expect(new Int16Value(-32768).toJSON()).toBe('-32768');
        });

        it('Int32Value', () => {
            expect(new Int32Value(2147483647).toJSON()).toBe('2147483647');
            expect(new Int32Value(-2147483648).toJSON()).toBe('-2147483648');
        });

        it('Int64Value', () => {
            expect(new Int64Value(BigInt('9223372036854775807')).toJSON()).toBe('9223372036854775807');
            expect(new Int64Value(BigInt('-9223372036854775808')).toJSON()).toBe('-9223372036854775808');
        });

        it('Int128Value', () => {
            expect(new Int128Value(BigInt('170141183460469231731687303715884105727')).toJSON()).toBe(
                '170141183460469231731687303715884105727',
            );
        });

        it('Uint8Value', () => {
            expect(new Uint8Value(255).toJSON()).toBe('255');
            expect(new Uint8Value(0).toJSON()).toBe('0');
        });

        it('Uint16Value', () => {
            expect(new Uint16Value(65535).toJSON()).toBe('65535');
        });

        it('Uint32Value', () => {
            expect(new Uint32Value(4294967295).toJSON()).toBe('4294967295');
            expect(new Uint32Value(128).toJSON()).toBe('128');
        });

        it('Uint64Value', () => {
            expect(new Uint64Value(BigInt('18446744073709551615')).toJSON()).toBe('18446744073709551615');
            expect(new Uint64Value(BigInt(2200180)).toJSON()).toBe('2200180');
            expect(new Uint64Value(BigInt(0)).toJSON()).toBe('0');
        });

        it('Uint128Value', () => {
            expect(new Uint128Value(BigInt('340282366920938463463374607431768211455')).toJSON()).toBe(
                '340282366920938463463374607431768211455',
            );
        });

        it('Float32Value', () => {
            expect(new Float32Value(1.5).toJSON()).toBe('1.5');
            expect(new Float32Value(0).toJSON()).toBe('0');
        });

        it('Float64Value', () => {
            expect(new Float64Value(34.244235695986326).toJSON()).toBe('34.244235695986326');
            expect(new Float64Value(0).toJSON()).toBe('0');
            expect(new Float64Value(-0).toJSON()).toBe('0');
        });

        it('DecimalValue', () => {
            expect(new DecimalValue('123.456789012345678901234567890').toJSON()).toBe(
                '123.456789012345678901234567890',
            );
        });
    });

    describe('non-numeric types serialize naturally', () => {
        it('BoolValue returns boolean', () => {
            expect(new BoolValue(true).toJSON()).toBe(true);
            expect(new BoolValue(false).toJSON()).toBe(false);
        });

        it('Utf8Value returns the string', () => {
            expect(new Utf8Value('hello').toJSON()).toBe('hello');
            expect(new Utf8Value('').toJSON()).toBe('');
        });

        it('Uuid4Value returns the uuid string', () => {
            const id = '00000000-0000-4000-8000-000000000001';
            expect(new Uuid4Value(id).toJSON()).toBe(id);
        });

        it('Uuid7Value returns the uuid string', () => {
            const id = '01890000-0000-7000-8000-000000000001';
            expect(new Uuid7Value(id).toJSON()).toBe(id);
        });

        it('IdentityIdValue returns the id string', () => {
            const id = '01890000-0000-7000-8000-000000000002';
            expect(new IdentityIdValue(id).toJSON()).toBe(id);
        });

        it('BlobValue returns hex string with 0x prefix', () => {
            expect(new BlobValue(new Uint8Array([0xab, 0xcd])).toJSON()).toBe('0xabcd');
        });

        it('DateValue returns ISO date string', () => {
            const d = DateValue.fromYMD(2026, 5, 1);
            expect(d.toJSON()).toBe(d.toString());
        });

        it('DateTimeValue returns ISO datetime string', () => {
            const dt = DateTimeValue.fromYMDHMS(2026, 5, 1, 12, 34, 56);
            expect(dt.toJSON()).toBe(dt.toString());
        });

        it('TimeValue returns time string', () => {
            const t = TimeValue.fromHMS(12, 34, 56);
            expect(t.toJSON()).toBe(t.toString());
        });

        it('DurationValue returns ISO duration string', () => {
            expect(DurationValue.fromSeconds(30).toJSON()).toBe('PT30S');
            expect(DurationValue.zero().toJSON()).toBe('PT0S');
        });
    });

    describe('unset values serialize as null', () => {

        it('NoneValue returns null', () => {
            expect(new NoneValue('Int32').toJSON()).toBeNull();
        });
    });

    describe('JSON.stringify integration', () => {
        it('Uint64Value (bigint-backed) does not throw and emits a quoted string', () => {
            expect(JSON.stringify({ x: new Uint64Value(BigInt('18446744073709551615')) })).toBe(
                '{"x":"18446744073709551615"}',
            );
        });

        it('Float64Value emits a quoted string, not a JSON number', () => {
            expect(JSON.stringify({ x: new Float64Value(34.244235695986326) })).toBe(
                '{"x":"34.244235695986326"}',
            );
        });

        it('Uint32Value (number-backed) emits a quoted string for consistency', () => {
            expect(JSON.stringify({ x: new Uint32Value(128) })).toBe('{"x":"128"}');
        });

        it('mixed-type row produces uniform string numerics, native booleans, null for unset', () => {
            const row = {
                flag: new BoolValue(true),
                count: new Uint32Value(128),
                big: new Uint64Value(BigInt('18446744073709551615')),
                ratio: new Float64Value(34.244235695986326),
                zero: new Float64Value(0),
                nothing: new NoneValue('Uint64'),
                label: new Utf8Value('hello'),
            };
            expect(JSON.stringify(row)).toBe(
                '{"flag":true,"count":"128","big":"18446744073709551615","ratio":"34.244235695986326","zero":"0","nothing":null,"label":"hello"}',
            );
        });

        it('arrays of rows roundtrip without bigint errors', () => {
            const rows = [
                { id: new Uint64Value(BigInt(1)), score: new Float64Value(1.1) },
                { id: new Uint64Value(BigInt(2)), score: new Float64Value(2.2) },
            ];
            expect(JSON.stringify(rows)).toBe(
                '[{"id":"1","score":"1.1"},{"id":"2","score":"2.2"}]',
            );
        });
    });
});
