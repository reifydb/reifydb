// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Float32Value} from '../../src';

describe('Float32Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const float32 = new Float32Value(3.14159);
            expect(float32.value).toBeCloseTo(3.14159, 5);
            expect(float32.type).toBe('Float32');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Float32Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Float32Value()).toThrow();
        });

        it('should accept zero', () => {
            const float32 = new Float32Value(0);
            expect(float32.value).toBe(0);
        });

        it('should accept negative zero', () => {
            const float32 = new Float32Value(-0);
            expect(float32.value).toBe(-0);
            expect(Object.is(float32.value, -0)).toBe(true);
        });

        it('should convert to Float32 precision', () => {
            // This number has more precision than Float32 can handle
            const float32 = new Float32Value(3.141592653589793);
            // Float32 precision is about 7 decimal digits
            expect(float32.value).not.toBe(3.141592653589793);
            expect(float32.value).toBeCloseTo(3.1415927, 6);
        });

        it('should handle positive infinity, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => new Float32Value(Infinity)).toThrow();
        });

        it('should handle negative infinity, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => new Float32Value(-Infinity)).toThrow();
        });

        it('should handle NaN, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => new Float32Value(NaN)).toThrow();
        });

        it('should throw error for values above max', () => {
            expect(() => new Float32Value(3.5e38)).toThrow('Float32 overflow: value 3.5e+38 exceeds maximum 3.4028235e+38');
        });

        it('should throw error for values below min', () => {
            expect(() => new Float32Value(-3.5e38)).toThrow('Float32 underflow: value -3.5e+38 exceeds minimum -3.4028235e+38');
        });

        it('should underflow to zero for very small positive values', () => {
            const float32 = new Float32Value(1e-39);
            expect(float32.value).toBe(0);
        });

        it('should underflow to zero for very small negative values', () => {
            const float32 = new Float32Value(-1e-39);
            expect(float32.value).toBe(0);
        });

        it('should preserve values near Float32 min positive', () => {
            const float32 = new Float32Value(1.175494e-38);
            expect(float32.value).toBeGreaterThan(0);
            expect(float32.value).toBeLessThan(1.2e-38);
        });

        it('should throw error for non-number value', () => {
            expect(() => new Float32Value("123" as any)).toThrow('Float32 value must be a number, got string');
        });
    });

    describe('parse', () => {
        it('should parse valid float string', () => {
            const float32 = Float32Value.parse('3.14159');
            expect(float32.value).toBeCloseTo(3.14159, 5);
        });

        it('should parse negative float string', () => {
            const float32 = Float32Value.parse('-3.14159');
            expect(float32.value).toBeCloseTo(-3.14159, 5);
        });

        it('should parse zero string', () => {
            const float32 = Float32Value.parse('0');
            expect(float32.value).toBe(0);
        });

        it('should parse exponential notation', () => {
            const float32 = Float32Value.parse('1.23e-5');
            expect(float32.value).toBeCloseTo(0.0000123, 8);
        });

        it('should parse positive exponential notation', () => {
            const float32 = Float32Value.parse('1.5e10');
            expect(float32.value).approximately(1.5e10, 512);
        });

        it('should parse infinity string, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => Float32Value.parse('Infinity')).toThrow();
        });

        it('should parse negative infinity string, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => Float32Value.parse('-Infinity')).toThrow();
        });

        it('should parse NaN string, rejected', () => {
            // the database forbids a non-finite float, so one must never become a value
            expect(() => Float32Value.parse('NaN')).toThrow();
        });

        it('should trim whitespace', () => {
            const float32 = Float32Value.parse('  3.14  ');
            expect(float32.value).toBeCloseTo(3.14, 5);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Float32Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Float32Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Float32Value.parse('abc')).toThrow('Cannot parse "abc" as Float32');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Float32Value.parse('3.14abc')).toThrow('Cannot parse "3.14abc" as Float32');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const float32 = new Float32Value(3.14);
            expect(float32.valueOf()).toBeCloseTo(3.14, 5);
        });

        it('should return zero', () => {
            const float32 = new Float32Value(0);
            expect(float32.valueOf()).toBe(0);
        });
    });

    describe('text', () => {
        it.each(['45.789', '0.1', '-3.4028235e+38', '16777216', '1.175494e-38', '0'])('shows %s as it was written', (text) => {
            // The digits past float32 precision are noise that nobody entered.
            expect(Float32Value.parse(text).toString()).toBe(text);
        });

        it('reads back as exactly the same value', () => {
            // One digit too few would change the value on the way to the server.
            for (const n of [1 / 3, 45.789, 0.1, 123456.789, 1.0000001, 9.999999e-7, 8388609.5]) {
                const value = new Float32Value(n);
                expect(Float32Value.parse(value.encode().value as string).value).toBe(value.value);
            }
        });
    });
});