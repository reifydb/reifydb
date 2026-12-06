// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Uint64Value} from '../../src';

describe('Uint64Value', () => {
    describe('constructor', () => {
        it('should create instance with valid bigint value', () => {
            const uint64 = new Uint64Value(BigInt(1000000));
            expect(uint64.value).toBe(BigInt(1000000));
            expect(uint64.type).toBe('Uint64');
        });

        it('should create instance with valid number value', () => {
            const uint64 = new Uint64Value(1000000);
            expect(uint64.value).toBe(BigInt(1000000));
            expect(uint64.type).toBe('Uint64');
        });

        it('should truncate decimal number to integer', () => {
            const uint64 = new Uint64Value(42.9);
            expect(uint64.value).toBe(BigInt(42));
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint64Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint64Value()).toThrow();
        });

        it('should accept minimum value 0', () => {
            const uint64 = new Uint64Value(BigInt(0));
            expect(uint64.value).toBe(BigInt(0));
        });

        it('should accept maximum value 18446744073709551615', () => {
            const uint64 = new Uint64Value(BigInt("18446744073709551615"));
            expect(uint64.value).toBe(BigInt("18446744073709551615"));
        });

        it('should accept large positive number', () => {
            const uint64 = new Uint64Value(BigInt("10000000000000000"));
            expect(uint64.value).toBe(BigInt("10000000000000000"));
        });

        it('should throw error for negative value', () => {
            expect(() => new Uint64Value(BigInt(-1))).toThrow('Uint64 value must be between 0 and 18446744073709551615, got -1');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Uint64Value(BigInt("18446744073709551616"))).toThrow('Uint64 value must be between 0 and 18446744073709551615, got 18446744073709551616');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const uint64 = Uint64Value.parse('1000000');
            expect(uint64.value).toBe(BigInt(1000000));
        });

        it('should parse minimum value string', () => {
            const uint64 = Uint64Value.parse('0');
            expect(uint64.value).toBe(BigInt(0));
        });

        it('should parse maximum value string', () => {
            const uint64 = Uint64Value.parse('18446744073709551615');
            expect(uint64.value).toBe(BigInt("18446744073709551615"));
        });

        it('should parse large positive number string', () => {
            const uint64 = Uint64Value.parse('10000000000000000');
            expect(uint64.value).toBe(BigInt("10000000000000000"));
        });

        it('should trim whitespace', () => {
            const uint64 = Uint64Value.parse('  1000000  ');
            expect(uint64.value).toBe(BigInt(1000000));
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint64Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint64Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Uint64Value.parse('abc')).toThrow('Cannot parse "abc" as Uint64');
        });

        it('should throw error for negative value string', () => {
            expect(() => Uint64Value.parse('-1')).toThrow('Uint64 value must be between 0 and 18446744073709551615, got -1');
        });

        it('should throw error for value outside range', () => {
            expect(() => Uint64Value.parse('18446744073709551616')).toThrow('Uint64 value must be between 0 and 18446744073709551615, got 18446744073709551616');
        });

        it('should throw error for decimal string', () => {
            expect(() => Uint64Value.parse('42.5')).toThrow('Cannot parse "42.5" as Uint64');
        });
    });

    describe('valueOf', () => {
        it('should return the bigint value', () => {
            const uint64 = new Uint64Value(BigInt(1000000));
            expect(uint64.valueOf()).toBe(BigInt(1000000));
        });

        it('should return zero', () => {
            const uint64 = new Uint64Value(0);
            expect(uint64.valueOf()).toBe(BigInt(0));
        });
    });

    describe('toNumber', () => {
        it('should convert bigint to number', () => {
            const uint64 = new Uint64Value(BigInt(1000000));
            expect(uint64.toNumber()).toBe(1000000);
        });

        it('should convert zero to number', () => {
            const uint64 = new Uint64Value(BigInt(0));
            expect(uint64.toNumber()).toBe(0);
        });

        it('should convert large value to number (with potential precision loss)', () => {
            const uint64 = new Uint64Value(BigInt("9007199254740993")); // Number.MAX_SAFE_INTEGER + 2
            const result = uint64.toNumber();
            expect(typeof result).toBe('number');
        });
    });
});