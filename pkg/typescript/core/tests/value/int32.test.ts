// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Int32Value} from '../../src';

describe('Int32Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const int32 = new Int32Value(100000);
            expect(int32.value).toBe(100000);
            expect(int32.type).toBe('Int32');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int32Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int32Value()).toThrow();
        });

        it('should accept minimum value -2147483648', () => {
            const int32 = new Int32Value(-2147483648);
            expect(int32.value).toBe(-2147483648);
        });

        it('should accept maximum value 2147483647', () => {
            const int32 = new Int32Value(2147483647);
            expect(int32.value).toBe(2147483647);
        });

        it('should accept zero', () => {
            const int32 = new Int32Value(0);
            expect(int32.value).toBe(0);
        });

        it('should throw error for value below minimum', () => {
            expect(() => new Int32Value(-2147483649)).toThrow('Int32 value must be between -2147483648 and 2147483647, got -2147483649');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Int32Value(2147483648)).toThrow('Int32 value must be between -2147483648 and 2147483647, got 2147483648');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Int32Value(42.5)).toThrow('Int32 value must be an integer, got 42.5');
        });

        it('should throw error for decimal close to integer', () => {
            expect(() => new Int32Value(100000.001)).toThrow('Int32 value must be an integer, got 100000.001');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const int32 = Int32Value.parse('100000');
            expect(int32.value).toBe(100000);
        });

        it('should parse negative integer string', () => {
            const int32 = Int32Value.parse('-100000');
            expect(int32.value).toBe(-100000);
        });

        it('should parse minimum value string', () => {
            const int32 = Int32Value.parse('-2147483648');
            expect(int32.value).toBe(-2147483648);
        });

        it('should parse maximum value string', () => {
            const int32 = Int32Value.parse('2147483647');
            expect(int32.value).toBe(2147483647);
        });

        it('should parse zero string', () => {
            const int32 = Int32Value.parse('0');
            expect(int32.value).toBe(0);
        });

        it('should trim whitespace', () => {
            const int32 = Int32Value.parse('  100000  ');
            expect(int32.value).toBe(100000);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int32Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int32Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Int32Value.parse('abc')).toThrow('Cannot parse "abc" as Int32');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Int32Value.parse('100000abc')).toThrow('Cannot parse "100000abc" as Int32');
        });

        it('should throw error for value outside range', () => {
            expect(() => Int32Value.parse('2147483648')).toThrow('Int32 value must be between -2147483648 and 2147483647, got 2147483648');
        });

        it('should throw error for decimal string', () => {
            expect(() => Int32Value.parse('42.5')).toThrow('Int32 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const int32 = new Int32Value(100000);
            expect(int32.valueOf()).toBe(100000);
        });

        it('should return negative value', () => {
            const int32 = new Int32Value(-100000);
            expect(int32.valueOf()).toBe(-100000);
        });

        it('should return zero', () => {
            const int32 = new Int32Value(0);
            expect(int32.valueOf()).toBe(0);
        });
    });
});