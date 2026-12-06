// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {
    BlobValue, BoolValue, DateValue, DateTimeValue, DecimalValue, Float32Value, Float64Value,
    Int1Value, Int16Value, Int32Value, Int64Value, Int128Value, DurationValue,
    TimeValue, Uint1Value, Uint16Value, Uint32Value, Uint64Value,
    Uint128Value, NoneValue, Utf8Value, Uuid4Value, Uuid7Value, IdentityIdValue, decode
} from '../../src';
import {NONE_VALUE} from '../../src/constant';

describe('Value encode method', () => {
    describe('BoolValue', () => {
        it('should encode true and be parseable', () => {
            const value = new BoolValue(true);
            const encoded = value.encode();

            expect(encoded.type).toBe('Bool');
            expect(encoded.value).toBe('true');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(true);
        });

        it('should encode false and be parseable', () => {
            const value = new BoolValue(false);
            const encoded = value.encode();

            expect(encoded.type).toBe('Bool');
            expect(encoded.value).toBe('false');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(false);
        });

        it('should encode a none Boolean through NoneValue', () => {
            // a none travels as an option type, so a bare Boolean can never carry the marker
            const encoded = new NoneValue('Bool').encode();

            expect(encoded.type).toEqual({Option: 'Bool'});
            expect(encoded.value).toBe(NONE_VALUE);

            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });
    });

    describe('Int32Value', () => {
        it('should encode positive number and be parseable', () => {
            const value = new Int32Value(42);
            const encoded = value.encode();

            expect(encoded.type).toBe('Int32');
            expect(encoded.value).toBe('42');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(42);
        });

        it('should encode negative number and be parseable', () => {
            const value = new Int32Value(-123);
            const encoded = value.encode();

            expect(encoded.type).toBe('Int32');
            expect(encoded.value).toBe('-123');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(-123);
        });

        it('should encode zero and be parseable', () => {
            const value = new Int32Value(0);
            const encoded = value.encode();

            expect(encoded.type).toBe('Int32');
            expect(encoded.value).toBe('0');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(0);
        });

        it('should encode a none Int32 through NoneValue', () => {
            // a none travels as an option type, so a bare Int32 can never carry the marker
            const encoded = new NoneValue('Int32').encode();

            expect(encoded.type).toEqual({Option: 'Int32'});
            expect(encoded.value).toBe(NONE_VALUE);

            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });
    });

    describe('Float32Value', () => {
        it('should encode positive float and be parseable', () => {
            const value = new Float32Value(3.14);
            const encoded = value.encode();

            expect(encoded.type).toBe('Float32');
            // Float32 has precision limitations, so check the encoded value is parseable
            expect(parseFloat(encoded.value)).toBeCloseTo(3.14);

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBeCloseTo(3.14);
        });

        it('should encode negative float and be parseable', () => {
            const value = new Float32Value(-2.5);
            const encoded = value.encode();

            expect(encoded.type).toBe('Float32');
            expect(encoded.value).toBe('-2.5');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBeCloseTo(-2.5);
        });
    });

    describe('Utf8Value', () => {
        it('should encode string and be parseable', () => {
            const value = new Utf8Value('hello world');
            const encoded = value.encode();

            expect(encoded.type).toBe('Utf8');
            expect(encoded.value).toBe('hello world');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe('hello world');
        });

        it('should encode empty string and be parseable', () => {
            const value = new Utf8Value('');
            const encoded = value.encode();

            expect(encoded.type).toBe('Utf8');
            expect(encoded.value).toBe('');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe('');
        });

        it('should encode unicode string and be parseable', () => {
            const value = new Utf8Value('🚀 Hello 世界');
            const encoded = value.encode();

            expect(encoded.type).toBe('Utf8');
            expect(encoded.value).toBe('🚀 Hello 世界');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe('🚀 Hello 世界');
        });
    });

    describe('DateValue', () => {
        it('should encode date and be parseable', () => {
            const value = new DateValue('2024-03-15');
            const encoded = value.encode();

            expect(encoded.type).toBe('Date');
            expect(encoded.value).toBe('2024-03-15');

            const decoded = decode(encoded);
            expect((decoded as DateValue).toString()).toBe('2024-03-15');
        });

        it('should encode leap year date and be parseable', () => {
            const value = new DateValue('2024-02-29');
            const encoded = value.encode();

            expect(encoded.type).toBe('Date');
            expect(encoded.value).toBe('2024-02-29');

            const decoded = decode(encoded);
            expect((decoded as DateValue).toString()).toBe('2024-02-29');
        });
    });

    describe('DurationValue', () => {
        it('should encode 1 hour duration and be parseable', () => {
            const value = DurationValue.fromHours(1);
            const encoded = value.encode();

            expect(encoded.type).toBe('Duration');
            expect(encoded.value).toBe('PT1H');

            const decoded = decode(encoded);
            expect((decoded as DurationValue).toIsoString()).toBe('PT1H');
        });

        it('should encode 5 days duration and be parseable', () => {
            const value = DurationValue.fromDays(5);
            const encoded = value.encode();

            expect(encoded.type).toBe('Duration');
            expect(encoded.value).toBe('P5D');

            const decoded = decode(encoded);
            expect((decoded as DurationValue).toIsoString()).toBe('P5D');
        });

        it('should encode zero duration and be parseable', () => {
            const value = DurationValue.zero();
            const encoded = value.encode();

            expect(encoded.type).toBe('Duration');
            expect(encoded.value).toBe('PT0S');

            const decoded = decode(encoded);
            expect((decoded as DurationValue).toIsoString()).toBe('PT0S');
        });
    });

    describe('Uuid4Value', () => {
        it('should encode UUID and be parseable', () => {
            const uuid = '550e8400-e29b-41d4-a716-446655440000';
            const value = new Uuid4Value(uuid);
            const encoded = value.encode();

            expect(encoded.type).toBe('Uuid4');
            expect(encoded.value).toBe(uuid);

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe(uuid);
        });

        it('should encode nil UUID and be parseable', () => {
            const value = Uuid4Value.nil();
            const encoded = value.encode();

            expect(encoded.type).toBe('Uuid4');
            expect(encoded.value).toBe('00000000-0000-0000-0000-000000000000');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBe('00000000-0000-0000-0000-000000000000');
        });
    });

    describe('NoneValue', () => {
        it('should encode none value as a typed none of its inner type', () => {
            const value = new NoneValue('Int32');
            const encoded = value.encode();

            expect(encoded.type).toEqual({Option: 'Int32'});
            expect(encoded.value).toBe(NONE_VALUE);

            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect((decoded as NoneValue).innerType).toBe('Int32');
            expect(decoded.valueOf()).toBeUndefined();
        });
    });

    describe('All integer types', () => {
        const intTypes = [
            {name: 'Int1Value', constructor: Int1Value, testValue: 42, expectBigInt: false},
            {name: 'Int16Value', constructor: Int16Value, testValue: 1000, expectBigInt: false},
            {name: 'Int64Value', constructor: Int64Value, testValue: 123456789, expectBigInt: true},
            {name: 'Int128Value', constructor: Int128Value, testValue: 12345, expectBigInt: true},
            {name: 'Uint1Value', constructor: Uint1Value, testValue: 42, expectBigInt: false},
            {name: 'Uint16Value', constructor: Uint16Value, testValue: 1000, expectBigInt: false},
            {name: 'Uint32Value', constructor: Uint32Value, testValue: 123456789, expectBigInt: false},
            {name: 'Uint64Value', constructor: Uint64Value, testValue: 123456789, expectBigInt: true},
            {name: 'Uint128Value', constructor: Uint128Value, testValue: 12345, expectBigInt: true}
        ] as const;

        intTypes.forEach(({name, constructor, testValue, expectBigInt}) => {
            it(`should encode ${name} and be parseable`, () => {
                const value = new constructor(testValue);
                const encoded = value.encode();

                expect(encoded.value).toBe(testValue.toString());

                const decoded = decode(encoded);
                if (expectBigInt) {
                    expect(decoded.valueOf()).toBe(BigInt(testValue));
                } else {
                    expect(decoded.valueOf()).toBe(testValue);
                }
            });
        });
    });

    describe('All float types', () => {
        it('should encode Float64Value and be parseable', () => {
            const value = new Float64Value(3.141592653589793);
            const encoded = value.encode();

            expect(encoded.type).toBe('Float64');
            expect(encoded.value).toBe('3.141592653589793');

            const decoded = decode(encoded);
            expect(decoded.valueOf()).toBeCloseTo(3.141592653589793);
        });
    });

    describe('None value encoding for all types', () => {
        it('should encode a none Blob through NoneValue', () => {
            // a none travels as an option type, so a bare Blob can never carry the marker
            const encoded = new NoneValue('Blob').encode();
            expect(encoded.type).toEqual({Option: 'Blob'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Date through NoneValue', () => {
            // a none travels as an option type, so a bare Date can never carry the marker
            const encoded = new NoneValue('Date').encode();
            expect(encoded.type).toEqual({Option: 'Date'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none DateTime through NoneValue', () => {
            // a none travels as an option type, so a bare DateTime can never carry the marker
            const encoded = new NoneValue('DateTime').encode();
            expect(encoded.type).toEqual({Option: 'DateTime'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Float32 through NoneValue', () => {
            // a none travels as an option type, so a bare Float32 can never carry the marker
            const encoded = new NoneValue('Float32').encode();
            expect(encoded.type).toEqual({Option: 'Float32'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Float64 through NoneValue', () => {
            // a none travels as an option type, so a bare Float64 can never carry the marker
            const encoded = new NoneValue('Float64').encode();
            expect(encoded.type).toEqual({Option: 'Float64'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Duration through NoneValue', () => {
            // a none travels as an option type, so a bare Duration can never carry the marker
            const encoded = new NoneValue('Duration').encode();
            expect(encoded.type).toEqual({Option: 'Duration'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Time through NoneValue', () => {
            // a none travels as an option type, so a bare Time can never carry the marker
            const encoded = new NoneValue('Time').encode();
            expect(encoded.type).toEqual({Option: 'Time'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Utf8 through NoneValue', () => {
            // a none travels as an option type, so a bare Utf8 can never carry the marker
            const encoded = new NoneValue('Utf8').encode();
            expect(encoded.type).toEqual({Option: 'Utf8'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Uuid4 through NoneValue', () => {
            // a none travels as an option type, so a bare Uuid4 can never carry the marker
            const encoded = new NoneValue('Uuid4').encode();
            expect(encoded.type).toEqual({Option: 'Uuid4'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Uuid7 through NoneValue', () => {
            // a none travels as an option type, so a bare Uuid7 can never carry the marker
            const encoded = new NoneValue('Uuid7').encode();
            expect(encoded.type).toEqual({Option: 'Uuid7'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none Decimal through NoneValue', () => {
            // a none travels as an option type, so a bare Decimal can never carry the marker
            const encoded = new NoneValue('Decimal').encode();
            expect(encoded.type).toEqual({Option: 'Decimal'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        it('should encode a none IdentityId through NoneValue', () => {
            // a none travels as an option type, so a bare IdentityId can never carry the marker
            const encoded = new NoneValue('IdentityId').encode();
            expect(encoded.type).toEqual({Option: 'IdentityId'});
            expect(encoded.value).toBe(NONE_VALUE);
            const decoded = decode(encoded);
            expect(decoded).toBeInstanceOf(NoneValue);
            expect(decoded.valueOf()).toBeUndefined();
        });

        const allIntTypes = [
            'Int1', 'Int16', 'Int32', 'Int64', 'Int128',
            'Uint1', 'Uint16', 'Uint32', 'Uint64', 'Uint128'
        ] as const;

        allIntTypes.forEach(name => {
            it(`should encode a none ${name} through NoneValue`, () => {
                // a none travels as an option type, so a bare integer type can never carry the marker
                const encoded = new NoneValue(name).encode();
                expect(encoded.type).toEqual({Option: name});
                expect(encoded.value).toBe(NONE_VALUE);
                const decoded = decode(encoded);
                expect(decoded).toBeInstanceOf(NoneValue);
                expect(decoded.valueOf()).toBeUndefined();
            });
        });
    });
});
