// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Uint16Value} from '../../src';

describe('Uint16Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const uint16 = new Uint16Value(30000);
            expect(uint16.value).toBe(30000);
            expect(uint16.type).toBe('Uint16');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint16Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint16Value()).toThrow();
        });

        it('should accept minimum value 0', () => {
            const uint16 = new Uint16Value(0);
            expect(uint16.value).toBe(0);
        });

        it('should accept maximum value 65535', () => {
            const uint16 = new Uint16Value(65535);
            expect(uint16.value).toBe(65535);
        });

        it('should throw error for negative value', () => {
            expect(() => new Uint16Value(-1)).toThrow('Uint16 value must be between 0 and 65535, got -1');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Uint16Value(65536)).toThrow('Uint16 value must be between 0 and 65535, got 65536');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Uint16Value(42.5)).toThrow('Uint16 value must be an integer, got 42.5');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const uint16 = Uint16Value.parse('30000');
            expect(uint16.value).toBe(30000);
        });

        it('should parse minimum value string', () => {
            const uint16 = Uint16Value.parse('0');
            expect(uint16.value).toBe(0);
        });

        it('should parse maximum value string', () => {
            const uint16 = Uint16Value.parse('65535');
            expect(uint16.value).toBe(65535);
        });

        it('should trim whitespace', () => {
            const uint16 = Uint16Value.parse('  30000  ');
            expect(uint16.value).toBe(30000);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint16Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint16Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Uint16Value.parse('abc')).toThrow('Cannot parse "abc" as Uint16');
        });

        it('should throw error for negative value string', () => {
            expect(() => Uint16Value.parse('-1')).toThrow('Uint16 value must be between 0 and 65535, got -1');
        });

        it('should throw error for value outside range', () => {
            expect(() => Uint16Value.parse('65536')).toThrow('Uint16 value must be between 0 and 65535, got 65536');
        });

        it('should throw error for decimal string', () => {
            expect(() => Uint16Value.parse('42.5')).toThrow('Uint16 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const uint16 = new Uint16Value(30000);
            expect(uint16.valueOf()).toBe(30000);
        });

        it('should return zero', () => {
            const uint16 = new Uint16Value(0);
            expect(uint16.valueOf()).toBe(0);
        });
    });
});