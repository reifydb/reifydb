// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Int16Value} from '../../src';

describe('Int16Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const int16 = new Int16Value(1000);
            expect(int16.value).toBe(1000);
            expect(int16.type).toBe('Int16');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int16Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int16Value()).toThrow();
        });

        it('should accept minimum value -32768', () => {
            const int16 = new Int16Value(-32768);
            expect(int16.value).toBe(-32768);
        });

        it('should accept maximum value 32767', () => {
            const int16 = new Int16Value(32767);
            expect(int16.value).toBe(32767);
        });

        it('should accept zero', () => {
            const int16 = new Int16Value(0);
            expect(int16.value).toBe(0);
        });

        it('should throw error for value below minimum', () => {
            expect(() => new Int16Value(-32769)).toThrow('Int16 value must be between -32768 and 32767, got -32769');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Int16Value(32768)).toThrow('Int16 value must be between -32768 and 32767, got 32768');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Int16Value(42.5)).toThrow('Int16 value must be an integer, got 42.5');
        });

        it('should throw error for decimal close to integer', () => {
            expect(() => new Int16Value(1000.001)).toThrow('Int16 value must be an integer, got 1000.001');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const int16 = Int16Value.parse('1000');
            expect(int16.value).toBe(1000);
        });

        it('should parse negative integer string', () => {
            const int16 = Int16Value.parse('-1000');
            expect(int16.value).toBe(-1000);
        });

        it('should parse minimum value string', () => {
            const int16 = Int16Value.parse('-32768');
            expect(int16.value).toBe(-32768);
        });

        it('should parse maximum value string', () => {
            const int16 = Int16Value.parse('32767');
            expect(int16.value).toBe(32767);
        });

        it('should parse zero string', () => {
            const int16 = Int16Value.parse('0');
            expect(int16.value).toBe(0);
        });

        it('should trim whitespace', () => {
            const int16 = Int16Value.parse('  1000  ');
            expect(int16.value).toBe(1000);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int16Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int16Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Int16Value.parse('abc')).toThrow('Cannot parse "abc" as Int16');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Int16Value.parse('1000abc')).toThrow('Cannot parse "1000abc" as Int16');
        });

        it('should throw error for value outside range', () => {
            expect(() => Int16Value.parse('32768')).toThrow('Int16 value must be between -32768 and 32767, got 32768');
        });

        it('should throw error for decimal string', () => {
            expect(() => Int16Value.parse('42.5')).toThrow('Int16 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const int16 = new Int16Value(1000);
            expect(int16.valueOf()).toBe(1000);
        });

        it('should return negative value', () => {
            const int16 = new Int16Value(-1000);
            expect(int16.valueOf()).toBe(-1000);
        });

        it('should return zero', () => {
            const int16 = new Int16Value(0);
            expect(int16.valueOf()).toBe(0);
        });
    });
});