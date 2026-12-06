// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Uint8Value} from '../../src';

describe('Uint8Value', () => {
    describe('constructor', () => {
        it('should create instance with valid value', () => {
            const uint8 = new Uint8Value(100);
            expect(uint8.value).toBe(100);
            expect(uint8.type).toBe('Uint8');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint8Value(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new Uint8Value()).toThrow();
        });

        it('should accept minimum value 0', () => {
            const uint8 = new Uint8Value(0);
            expect(uint8.value).toBe(0);
        });

        it('should accept maximum value 255', () => {
            const uint8 = new Uint8Value(255);
            expect(uint8.value).toBe(255);
        });

        it('should throw error for negative value', () => {
            expect(() => new Uint8Value(-1)).toThrow('Uint8 value must be between 0 and 255, got -1');
        });

        it('should throw error for value above maximum', () => {
            expect(() => new Uint8Value(256)).toThrow('Uint8 value must be between 0 and 255, got 256');
        });

        it('should throw error for non-integer value', () => {
            expect(() => new Uint8Value(42.5)).toThrow('Uint8 value must be an integer, got 42.5');
        });
    });

    describe('parse', () => {
        it('should parse valid integer string', () => {
            const uint8 = Uint8Value.parse('100');
            expect(uint8.value).toBe(100);
        });

        it('should parse minimum value string', () => {
            const uint8 = Uint8Value.parse('0');
            expect(uint8.value).toBe(0);
        });

        it('should parse maximum value string', () => {
            const uint8 = Uint8Value.parse('255');
            expect(uint8.value).toBe(255);
        });

        it('should trim whitespace', () => {
            const uint8 = Uint8Value.parse('  100  ');
            expect(uint8.value).toBe(100);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint8Value.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => Uint8Value.parse('   ')).toThrow();
        });

        it('should throw error for non-numeric string', () => {
            expect(() => Uint8Value.parse('abc')).toThrow('Cannot parse "abc" as Uint8');
        });

        it('should throw error for negative value string', () => {
            expect(() => Uint8Value.parse('-1')).toThrow('Uint8 value must be between 0 and 255, got -1');
        });

        it('should throw error for value outside range', () => {
            expect(() => Uint8Value.parse('256')).toThrow('Uint8 value must be between 0 and 255, got 256');
        });

        it('should throw error for decimal string', () => {
            expect(() => Uint8Value.parse('42.5')).toThrow('Uint8 value must be an integer, got 42.5');
        });
    });

    describe('valueOf', () => {
        it('should return the numeric value', () => {
            const uint8 = new Uint8Value(100);
            expect(uint8.valueOf()).toBe(100);
        });

        it('should return zero', () => {
            const uint8 = new Uint8Value(0);
            expect(uint8.valueOf()).toBe(0);
        });
    });
});