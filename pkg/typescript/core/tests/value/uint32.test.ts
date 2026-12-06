// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Uint32Value} from '../../src';

describe('Uint32Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const uint32 = new Uint32Value(1000000);
            expect(uint32.value).toBe(1000000);
            expect(uint32.type).toBe('Uint32');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint32Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint32Value()).toThrow();
        });

        it('should accept minimum value 0', () => {
            const uint32 = new Uint32Value(0);
            expect(uint32.value).toBe(0);
        });

        it('should accept maximum value 4294967295', () => {
            const uint32 = new Uint32Value(4294967295);
            expect(uint32.value).toBe(4294967295);
        });

        it('should throw error for negative value', () => {
            expect(() => new Uint32Value(-1)).toThrow('Uint32 value must be between 0 and 4294967295, got -1');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Uint32Value(4294967296)).toThrow('Uint32 value must be between 0 and 4294967295, got 4294967296');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Uint32Value(42.5)).toThrow('Uint32 value must be an integer, got 42.5');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const uint32 = Uint32Value.parse('1000000');
            expect(uint32.value).toBe(1000000);
        });

        it('should parse minimum value string', () => {
            const uint32 = Uint32Value.parse('0');
            expect(uint32.value).toBe(0);
        });

        it('should parse maximum value string', () => {
            const uint32 = Uint32Value.parse('4294967295');
            expect(uint32.value).toBe(4294967295);
        });

        it('should trim whitespace', () => {
            const uint32 = Uint32Value.parse('  1000000  ');
            expect(uint32.value).toBe(1000000);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint32Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint32Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Uint32Value.parse('abc')).toThrow('Cannot parse "abc" as Uint32');
        });

        it('should throw error for negative value string', () => {
            expect(() => Uint32Value.parse('-1')).toThrow('Uint32 value must be between 0 and 4294967295, got -1');
        });

        it('should throw error for value outside range', () => {
            expect(() => Uint32Value.parse('4294967296')).toThrow('Uint32 value must be between 0 and 4294967295, got 4294967296');
        });

        it('should throw error for decimal string', () => {
            expect(() => Uint32Value.parse('42.5')).toThrow('Uint32 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const uint32 = new Uint32Value(1000000);
            expect(uint32.valueOf()).toBe(1000000);
        });

        it('should return zero', () => {
            const uint32 = new Uint32Value(0);
            expect(uint32.valueOf()).toBe(0);
        });
    });
});