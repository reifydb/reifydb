// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {BoolValue} from '../../src';

describe('BoolValue', () => {
    describe('constructor', () => {
        it('should create instance with true value', () => {
            const bool = new BoolValue(true);
            expect(bool.value).toBe(true);
            expect(bool.type).toBe('Bool');
        });

        it('should create instance with false value', () => {
            const bool = new BoolValue(false);
            expect(bool.value).toBe(false);
            expect(bool.type).toBe('Bool');
        });

        it('should reject undefined', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new BoolValue(undefined)).toThrow();
        });

        it('should reject no arguments', () => {
            // a non-option value must always be defined, a none is carried by NoneValue
            expect(() => new BoolValue()).toThrow();
        });

        it('should throw error for non-boolean value', () => {
            expect(() => new BoolValue(1 as any)).toThrow('Boolean value must be a boolean, got number');
            expect(() => new BoolValue("true" as any)).toThrow('Boolean value must be a boolean, got string');
        });
    });

    describe('parse', () => {
        it('should parse "true" string', () => {
            const bool = BoolValue.parse('true');
            expect(bool.value).toBe(true);
        });

        it('should parse "false" string', () => {
            const bool = BoolValue.parse('false');
            expect(bool.value).toBe(false);
        });

        it('should parse "TRUE" string (case insensitive)', () => {
            const bool = BoolValue.parse('TRUE');
            expect(bool.value).toBe(true);
        });

        it('should parse "FALSE" string (case insensitive)', () => {
            const bool = BoolValue.parse('FALSE');
            expect(bool.value).toBe(false);
        });

        it('should trim whitespace', () => {
            const bool = BoolValue.parse('  true  ');
            expect(bool.value).toBe(true);
        });

        it('should reject an empty string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => BoolValue.parse('')).toThrow();
        });

        it('should reject a whitespace-only string', () => {
            // a non-option value must always be defined, so blank text is not a value
            expect(() => BoolValue.parse('   ')).toThrow();
        });

        it('should reject the none marker', () => {
            // a non-option value must always be defined, so the none marker is not a value
            expect(() => BoolValue.parse('⟪none⟫')).toThrow();
        });

        it('should throw error for invalid string', () => {
            expect(() => BoolValue.parse('maybe')).toThrow('Cannot parse "maybe" as Boolean');
            expect(() => BoolValue.parse('2')).toThrow('Cannot parse "2" as Boolean');
            expect(() => BoolValue.parse('truee')).toThrow('Cannot parse "truee" as Boolean');
        });
    });

    describe('valueOf', () => {
        it('should return true', () => {
            const bool = new BoolValue(true);
            expect(bool.valueOf()).toBe(true);
        });

        it('should return false', () => {
            const bool = new BoolValue(false);
            expect(bool.valueOf()).toBe(false);
        });

    });
});