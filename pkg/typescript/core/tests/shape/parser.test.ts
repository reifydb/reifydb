// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {parseValue} from '../../src/shape/parser';
import {ShapeNode} from '../../src/shape';
import {
    BlobValue, BoolValue, DateValue, DateTimeValue, DecimalValue,
    Float32Value, Float64Value,
    Int8Value, Int16Value, Int32Value, Int64Value, Int128Value,
    DurationValue, TimeValue,
    Uint8Value, Uint16Value, Uint32Value, Uint64Value, Uint128Value,
    NoneValue, Utf8Value, Uuid4Value, Uuid7Value, IdentityIdValue, Option, isOption
} from '../../src/value';
import {ForeignOption} from '../foreign-option';

describe('parseValue', () => {
    describe('primitive kind', () => {
        const primitiveTests: Array<{type: string, value: any, expectedClass: any}> = [
            {type: 'Bool', value: true, expectedClass: BoolValue},
            {type: 'Int8', value: 42, expectedClass: Int8Value},
            {type: 'Int16', value: 1000, expectedClass: Int16Value},
            {type: 'Int32', value: 100000, expectedClass: Int32Value},
            {type: 'Int64', value: 123456789, expectedClass: Int64Value},
            {type: 'Int128', value: 12345, expectedClass: Int128Value},
            {type: 'Uint8', value: 42, expectedClass: Uint8Value},
            {type: 'Uint16', value: 1000, expectedClass: Uint16Value},
            {type: 'Uint32', value: 100000, expectedClass: Uint32Value},
            {type: 'Uint64', value: 123456789, expectedClass: Uint64Value},
            {type: 'Uint128', value: 12345, expectedClass: Uint128Value},
            {type: 'Float32', value: 3.14, expectedClass: Float32Value},
            {type: 'Float64', value: 3.141592653589793, expectedClass: Float64Value},
            {type: 'Utf8', value: 'hello', expectedClass: Utf8Value},
            {type: 'Date', value: '2024-03-15', expectedClass: DateValue},
            {type: 'DateTime', value: '2024-03-15T10:30:00Z', expectedClass: DateTimeValue},
            {type: 'Time', value: '10:30:00', expectedClass: TimeValue},
            {type: 'Duration', value: 'PT1H', expectedClass: DurationValue},
            {type: 'Uuid4', value: '550e8400-e29b-41d4-a716-446655440000', expectedClass: Uuid4Value},
            {type: 'Uuid7', value: '01932c07-a000-7000-8000-000000000000', expectedClass: Uuid7Value},
            {type: 'Decimal', value: '123.456', expectedClass: DecimalValue},
        ];

        primitiveTests.forEach(({type, value, expectedClass}) => {
            it(`should parse ${type} with actual value`, () => {
                const shape: ShapeNode = {kind: 'primitive', type};
                const result = parseValue(shape, value);
                expect(result).toBeInstanceOf(expectedClass);
            });
        });

        it('should return undefined for None type with undefined value', () => {
            const shape: ShapeNode = {kind: 'primitive', type: 'None'};
            expect(parseValue(shape, undefined)).toBeUndefined();
        });

        it('should parse None type with non-null value', () => {
            const shape: ShapeNode = {kind: 'primitive', type: 'None'};
            const result = parseValue(shape, 'anything');
            expect(result).toBeInstanceOf(NoneValue);
        });

        it('should return undefined for null value', () => {
            const shape: ShapeNode = {kind: 'primitive', type: 'Int32'};
            expect(parseValue(shape, null)).toBeUndefined();
        });

        it('should return undefined for undefined value', () => {
            const shape: ShapeNode = {kind: 'primitive', type: 'Int32'};
            expect(parseValue(shape, undefined)).toBeUndefined();
        });
    });

    describe('value kind', () => {
        const valueTests: Array<{type: string, value: any, expectedClass: any}> = [
            {type: 'Bool', value: true, expectedClass: BoolValue},
            {type: 'Int8', value: 42, expectedClass: Int8Value},
            {type: 'Int16', value: 1000, expectedClass: Int16Value},
            {type: 'Int32', value: 100000, expectedClass: Int32Value},
            {type: 'Int64', value: 123456789, expectedClass: Int64Value},
            {type: 'Int128', value: 12345, expectedClass: Int128Value},
            {type: 'Uint8', value: 42, expectedClass: Uint8Value},
            {type: 'Uint16', value: 1000, expectedClass: Uint16Value},
            {type: 'Uint32', value: 100000, expectedClass: Uint32Value},
            {type: 'Uint64', value: 123456789, expectedClass: Uint64Value},
            {type: 'Uint128', value: 12345, expectedClass: Uint128Value},
            {type: 'Float32', value: 3.14, expectedClass: Float32Value},
            {type: 'Float64', value: 3.141592653589793, expectedClass: Float64Value},
            {type: 'Utf8', value: 'hello', expectedClass: Utf8Value},
            {type: 'Date', value: '2024-03-15', expectedClass: DateValue},
            {type: 'DateTime', value: '2024-03-15T10:30:00Z', expectedClass: DateTimeValue},
            {type: 'Time', value: '10:30:00', expectedClass: TimeValue},
            {type: 'Duration', value: 'PT1H', expectedClass: DurationValue},
            {type: 'Uuid4', value: '550e8400-e29b-41d4-a716-446655440000', expectedClass: Uuid4Value},
            {type: 'Uuid7', value: '01932c07-a000-7000-8000-000000000000', expectedClass: Uuid7Value},
            {type: 'Decimal', value: '123.456', expectedClass: DecimalValue},
        ];

        valueTests.forEach(({type, value, expectedClass}) => {
            it(`should parse value kind ${type} with actual value`, () => {
                const shape: ShapeNode = {kind: 'value', type};
                const result = parseValue(shape, value);
                expect(result).toBeInstanceOf(expectedClass);
            });
        });

        it('should parse value kind None', () => {
            const shape: ShapeNode = {kind: 'value', type: 'None'};
            const result = parseValue(shape, undefined);
            expect(result).toBeUndefined();
        });

        it('should return undefined for null value with value kind', () => {
            const shape: ShapeNode = {kind: 'value', type: 'Int32'};
            expect(parseValue(shape, null)).toBeUndefined();
        });

        it('should return undefined for undefined value with value kind', () => {
            const shape: ShapeNode = {kind: 'value', type: 'Int32'};
            expect(parseValue(shape, undefined)).toBeUndefined();
        });
    });

    describe('option kind', () => {
        it('should return a typed None for undefined and null', () => {
            const shape: ShapeNode = {kind: 'option', inner: {kind: 'primitive', type: 'Int32'}};
            for (const missing of [undefined, null]) {
                const result = parseValue(shape, missing);
                expect(result.isNone()).toBe(true);
                expect(result.type).toEqual({Option: 'Int32'});
            }
        });

        it('should lift a bare value into a Some over the parsed inner shape', () => {
            const shape: ShapeNode = {kind: 'option', inner: {kind: 'primitive', type: 'Int32'}};
            const result = parseValue(shape, 42);
            expect(result).toBeInstanceOf(Option);
            expect(result.unwrap()).toBeInstanceOf(Int32Value);
        });

        it('should parse the inner shape through a Some and keep a None as it is', () => {
            const shape: ShapeNode = {kind: 'option', inner: {kind: 'value', type: 'Utf8'}};
            const some = parseValue(shape, Option.some('hello'));
            expect(some.unwrap()).toBeInstanceOf(Utf8Value);
            expect(some.unwrap().value).toBe('hello');
            const none = parseValue(shape, Option.none('Utf8'));
            expect(none.isNone()).toBe(true);
            expect(none.type).toEqual({Option: 'Utf8'});
        });

        it('should parse through an Option from another copy of the module instead of wrapping it again', () => {
            const shape: ShapeNode = {kind: 'option', inner: {kind: 'value', type: 'Utf8'}};
            const some = parseValue(shape, ForeignOption.some('hello'));
            expect(isOption(some)).toBe(true);
            expect(some.unwrap()).toBeInstanceOf(Utf8Value);
            expect(some.unwrap().value).toBe('hello');
            const none = parseValue(shape, ForeignOption.none('Utf8'));
            expect(none.isNone()).toBe(true);
            expect(none.type).toEqual({Option: 'Utf8'});
        });

        it('should return a typed None for option wrapping value kind with undefined and null', () => {
            const shape: ShapeNode = {kind: 'option', inner: {kind: 'value', type: 'Utf8'}};
            for (const missing of [undefined, null]) {
                const result = parseValue(shape, missing);
                expect(result.isNone()).toBe(true);
                expect(result.type).toEqual({Option: 'Utf8'});
            }
        });
    });

    describe('object kind', () => {
        it('should parse object with primitive fields', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {
                    name: {kind: 'primitive', type: 'Utf8'},
                    age: {kind: 'primitive', type: 'Int32'},
                }
            };
            const result = parseValue(shape, {name: 'Alice', age: 30});
            expect(result.name).toBeInstanceOf(Utf8Value);
            expect(result.age).toBeInstanceOf(Int32Value);
        });

        it('should parse object with option fields', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {
                    name: {kind: 'primitive', type: 'Utf8'},
                    nickname: {kind: 'option', inner: {kind: 'primitive', type: 'Utf8'}},
                }
            };
            const result = parseValue(shape, {name: 'Alice', nickname: Option.none('Utf8')});
            expect(result.name).toBeInstanceOf(Utf8Value);
            expect(result.nickname.isNone()).toBe(true);
        });

        it('should return undefined for null object', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {name: {kind: 'primitive', type: 'Utf8'}}
            };
            expect(parseValue(shape, null)).toBeUndefined();
        });

        it('should return undefined for undefined object', () => {
            const shape: ShapeNode = {
                kind: 'object',
                properties: {name: {kind: 'primitive', type: 'Utf8'}}
            };
            expect(parseValue(shape, undefined)).toBeUndefined();
        });
    });

    describe('array kind', () => {
        it('should parse array of primitives', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            const result = parseValue(shape, [1, 2, 3]);
            expect(result).toHaveLength(3);
            expect(result[0]).toBeInstanceOf(Int32Value);
            expect(result[1]).toBeInstanceOf(Int32Value);
            expect(result[2]).toBeInstanceOf(Int32Value);
        });

        it('should return empty array for non-array input', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(parseValue(shape, 'not an array')).toEqual([]);
        });

        it('should return empty array for null', () => {
            const shape: ShapeNode = {kind: 'array', items: {kind: 'primitive', type: 'Int32'}};
            expect(parseValue(shape, null)).toEqual([]);
        });
    });

    describe('unknown kind', () => {
        it('should throw for unknown shape kind', () => {
            const shape = {kind: 'unknown'} as any;
            expect(() => parseValue(shape, 42)).toThrow('Unknown shape kind: unknown');
        });
    });
});
