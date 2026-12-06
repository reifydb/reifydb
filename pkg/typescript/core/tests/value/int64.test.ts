// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Int64Value} from '../../src';

describe('Int64Value', () => {
    describe('constructor', () => {
        it('should create instance with valid bigint value', () => {
            const int64 = new Int64Value(BigInt(100000));
            expect(int64.value).toBe(BigInt(100000));
            expect(int64.type).toBe('Int64');
        });

        it('should create instance with valid number value', () => {
            const int64 = new Int64Value(100000);
            expect(int64.value).toBe(BigInt(100000));
            expect(int64.type).toBe('Int64');
        });

        it('should truncate decimal number to integer', () => {
            const int64 = new Int64Value(42.9);
            expect(int64.value).toBe(BigInt(42));
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int64Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int64Value()).toThrow();
        });

        it('should accept minimum value -9223372036854775808', () => {
            const int64 = new Int64Value(BigInt("-9223372036854775808"));
            expect(int64.value).toBe(BigInt("-9223372036854775808"));
        });

        it('should accept maximum value 9223372036854775807', () => {
            const int64 = new Int64Value(BigInt("9223372036854775807"));
            expect(int64.value).toBe(BigInt("9223372036854775807"));
        });

        it('should accept zero', () => {
            const int64 = new Int64Value(0);
            expect(int64.value).toBe(BigInt(0));
        });

        it('should accept large positive number', () => {
            const int64 = new Int64Value(BigInt("1000000000000000"));
            expect(int64.value).toBe(BigInt("1000000000000000"));
        });

        it('should accept large negative number', () => {
            const int64 = new Int64Value(BigInt("-1000000000000000"));
            expect(int64.value).toBe(BigInt("-1000000000000000"));
        });

        it('should throw error for value below minimum', () => {
            expect(() => new Int64Value(BigInt("-9223372036854775809"))).toThrow('Int64 value must be between -9223372036854775808 and 9223372036854775807, got -9223372036854775809');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Int64Value(BigInt("9223372036854775808"))).toThrow('Int64 value must be between -9223372036854775808 and 9223372036854775807, got 9223372036854775808');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const int64 = Int64Value.parse('100000');
            expect(int64.value).toBe(BigInt(100000));
        });

        it('should parse negative integer string', () => {
            const int64 = Int64Value.parse('-100000');
            expect(int64.value).toBe(BigInt(-100000));
        });

        it('should parse minimum value string', () => {
            const int64 = Int64Value.parse('-9223372036854775808');
            expect(int64.value).toBe(BigInt("-9223372036854775808"));
        });

        it('should parse maximum value string', () => {
            const int64 = Int64Value.parse('9223372036854775807');
            expect(int64.value).toBe(BigInt("9223372036854775807"));
        });

        it('should parse zero string', () => {
            const int64 = Int64Value.parse('0');
            expect(int64.value).toBe(BigInt(0));
        });

        it('should parse large positive number string', () => {
            const int64 = Int64Value.parse('1000000000000000');
            expect(int64.value).toBe(BigInt("1000000000000000"));
        });

        it('should parse large negative number string', () => {
            const int64 = Int64Value.parse('-1000000000000000');
            expect(int64.value).toBe(BigInt("-1000000000000000"));
        });

        it('should trim whitespace', () => {
            const int64 = Int64Value.parse('  100000  ');
            expect(int64.value).toBe(BigInt(100000));
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int64Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int64Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Int64Value.parse('abc')).toThrow('Cannot parse "abc" as Int64');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Int64Value.parse('100000abc')).toThrow('Cannot parse "100000abc" as Int64');
        });

        it('should throw error for value outside range', () => {
            expect(() => Int64Value.parse('9223372036854775808')).toThrow('Int64 value must be between -9223372036854775808 and 9223372036854775807, got 9223372036854775808');
        });

        it('should throw error for decimal string', () => {
            expect(() => Int64Value.parse('42.5')).toThrow('Cannot parse "42.5" as Int64');
        });
    });

    describe('valueOf', () => {
        it('should return the bigint value', () => {
            const int64 = new Int64Value(BigInt(100000));
            expect(int64.valueOf()).toBe(BigInt(100000));
        });

        it('should return negative value', () => {
            const int64 = new Int64Value(BigInt(-100000));
            expect(int64.valueOf()).toBe(BigInt(-100000));
        });

        it('should return zero', () => {
            const int64 = new Int64Value(0);
            expect(int64.valueOf()).toBe(BigInt(0));
        });
    });
});