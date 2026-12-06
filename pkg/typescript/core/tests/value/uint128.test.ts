// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Uint128Value} from '../../src';

describe('Uint128Value', () => {
    describe('constructor', () => {
        it('should create instance with valid bigint value', () => {
            const uint128 = new Uint128Value(BigInt(1000000));
            expect(uint128.value).toBe(BigInt(1000000));
            expect(uint128.type).toBe('Uint128');
        });

        it('should create instance with valid number value', () => {
            const uint128 = new Uint128Value(1000000);
            expect(uint128.value).toBe(BigInt(1000000));
            expect(uint128.type).toBe('Uint128');
        });

        it('should create instance with valid string value', () => {
            const uint128 = new Uint128Value("1000000");
            expect(uint128.value).toBe(BigInt(1000000));
            expect(uint128.type).toBe('Uint128');
        });

        it('should truncate decimal number to integer', () => {
            const uint128 = new Uint128Value(42.9);
            expect(uint128.value).toBe(BigInt(42));
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint128Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint128Value()).toThrow();
        });

        it('should accept minimum value 0', () => {
            const uint128 = new Uint128Value(BigInt(0));
            expect(uint128.value).toBe(BigInt(0));
        });

        it('should accept maximum value 340282366920938463463374607431768211455', () => {
            const uint128 = new Uint128Value(BigInt("340282366920938463463374607431768211455"));
            expect(uint128.value).toBe(BigInt("340282366920938463463374607431768211455"));
        });

        it('should accept very large positive number', () => {
            const uint128 = new Uint128Value(BigInt("100000000000000000000000000000000000"));
            expect(uint128.value).toBe(BigInt("100000000000000000000000000000000000"));
        });

        it('should accept number beyond JavaScript safe integer range', () => {
            const uint128 = new Uint128Value("99999999999999999999999999999999999999");
            expect(uint128.value).toBe(BigInt("99999999999999999999999999999999999999"));
        });

        it('should throw error for invalid string value', () => {
            expect(() => new Uint128Value("not a number")).toThrow('Uint128 value must be a valid integer, got not a number');
        });

        it('should throw error for negative value', () => {
            expect(() => new Uint128Value(BigInt(-1))).toThrow('Uint128 value must be between 0 and 340282366920938463463374607431768211455, got -1');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Uint128Value(BigInt("340282366920938463463374607431768211456"))).toThrow('Uint128 value must be between 0 and 340282366920938463463374607431768211455, got 340282366920938463463374607431768211456');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const uint128 = Uint128Value.parse('1000000');
            expect(uint128.value).toBe(BigInt(1000000));
        });

        it('should parse minimum value string', () => {
            const uint128 = Uint128Value.parse('0');
            expect(uint128.value).toBe(BigInt(0));
        });

        it('should parse maximum value string', () => {
            const uint128 = Uint128Value.parse('340282366920938463463374607431768211455');
            expect(uint128.value).toBe(BigInt("340282366920938463463374607431768211455"));
        });

        it('should parse very large positive number string', () => {
            const uint128 = Uint128Value.parse('100000000000000000000000000000000000');
            expect(uint128.value).toBe(BigInt("100000000000000000000000000000000000"));
        });

        it('should trim whitespace', () => {
            const uint128 = Uint128Value.parse('  1000000  ');
            expect(uint128.value).toBe(BigInt(1000000));
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint128Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint128Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Uint128Value.parse('abc')).toThrow('Cannot parse "abc" as Uint128');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Uint128Value.parse('1000000abc')).toThrow('Cannot parse "1000000abc" as Uint128');
        });

        it('should throw error for negative value string', () => {
            expect(() => Uint128Value.parse('-1')).toThrow('Uint128 value must be between 0 and 340282366920938463463374607431768211455, got -1');
        });

        it('should throw error for value outside range', () => {
            expect(() => Uint128Value.parse('340282366920938463463374607431768211456')).toThrow('Uint128 value must be between 0 and 340282366920938463463374607431768211455, got 340282366920938463463374607431768211456');
        });

        it('should throw error for decimal string', () => {
            expect(() => Uint128Value.parse('42.5')).toThrow('Cannot parse "42.5" as Uint128');
        });
    });

    describe('valueOf', () => {
        it('should return the bigint value', () => {
            const uint128 = new Uint128Value(BigInt(1000000));
            expect(uint128.valueOf()).toBe(BigInt(1000000));
        });

        it('should return zero', () => {
            const uint128 = new Uint128Value(0);
            expect(uint128.valueOf()).toBe(BigInt(0));
        });
    });

    describe('toString', () => {
        it('should convert bigint to string', () => {
            const uint128 = new Uint128Value(BigInt(1000000));
            expect(uint128.toString()).toBe('1000000');
        });

        it('should convert zero to string', () => {
            const uint128 = new Uint128Value(BigInt(0));
            expect(uint128.toString()).toBe('0');
        });

        it('should convert very large number to string', () => {
            const uint128 = new Uint128Value(BigInt("100000000000000000000000000000000000"));
            expect(uint128.toString()).toBe('100000000000000000000000000000000000');
        });
    });
});