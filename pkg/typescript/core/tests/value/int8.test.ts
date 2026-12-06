// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Int8Value} from '../../src';

describe('Int8Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const int8 = new Int8Value(42);
            expect(int8.value).toBe(42);
            expect(int8.type).toBe('Int8');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int8Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Int8Value()).toThrow();
        });

        it('should accept minimum value -128', () => {
            const int8 = new Int8Value(-128);
            expect(int8.value).toBe(-128);
        });

        it('should accept maximum value 127', () => {
            const int8 = new Int8Value(127);
            expect(int8.value).toBe(127);
        });

        it('should accept zero', () => {
            const int8 = new Int8Value(0);
            expect(int8.value).toBe(0);
        });

        it('should throw error for value below minimum', () => {
            expect(() => new Int8Value(-129)).toThrow('Int8 value must be between -128 and 127, got -129');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Int8Value(128)).toThrow('Int8 value must be between -128 and 127, got 128');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Int8Value(42.5)).toThrow('Int8 value must be an integer, got 42.5');
        });

        it('should throw error for decimal close to integer', () => {
            expect(() => new Int8Value(42.001)).toThrow('Int8 value must be an integer, got 42.001');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const int8 = Int8Value.parse('42');
            expect(int8.value).toBe(42);
        });

        it('should parse negative integer string', () => {
            const int8 = Int8Value.parse('-42');
            expect(int8.value).toBe(-42);
        });

        it('should parse minimum value string', () => {
            const int8 = Int8Value.parse('-128');
            expect(int8.value).toBe(-128);
        });

        it('should parse maximum value string', () => {
            const int8 = Int8Value.parse('127');
            expect(int8.value).toBe(127);
        });

        it('should parse zero string', () => {
            const int8 = Int8Value.parse('0');
            expect(int8.value).toBe(0);
        });

        it('should trim whitespace', () => {
            const int8 = Int8Value.parse('  42  ');
            expect(int8.value).toBe(42);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int8Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Int8Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Int8Value.parse('abc')).toThrow('Cannot parse "abc" as Int8');
        });

        it('should throw error for mixed alphanumeric', () => {
            expect(() => Int8Value.parse('42abc')).toThrow('Cannot parse "42abc" as Int8');
        });

        it('should throw error for value outside range', () => {
            expect(() => Int8Value.parse('128')).toThrow('Int8 value must be between -128 and 127, got 128');
        });

        it('should throw error for decimal string', () => {
            expect(() => Int8Value.parse('42.5')).toThrow('Int8 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const int8 = new Int8Value(42);
            expect(int8.valueOf()).toBe(42);
        });

        it('should return negative value', () => {
            const int8 = new Int8Value(-42);
            expect(int8.valueOf()).toBe(-42);
        });

        it('should return zero', () => {
            const int8 = new Int8Value(0);
            expect(int8.valueOf()).toBe(0);
        });
    });
});