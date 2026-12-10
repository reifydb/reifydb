// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { describe, expect, it } from 'vitest';
import { NONE_VALUE, NoneValue } from '../../src';

describe('NoneValue', () => {
    describe('constructor', () => {
        it('should create instance with specified innerType', () => {
            const value = new NoneValue('Int32');
            expect(value.value).toBeUndefined();
            expect(value.type).toBe('Int32');
            expect(value.innerType).toBe('Int32');
        });

        it('refuses to encode an optional inner type, since optional is one flag on the slot', () => {
            // a none of an optional type would reach the wire as a nested Option
            const value = new NoneValue({Option: 'Int32'} as any);
            expect(() => value.encode()).toThrow('`Option` cannot hold an optional type');
        });
    });

    describe('isNone', () => {
        it('should always return true', () => {
            const value = new NoneValue('Int32');
            expect(value.isNone()).toBe(true);
        });
    });

    describe('toString', () => {
        it('should format as "none"', () => {
            const value = new NoneValue('Int32');
            expect(value.toString()).toBe('none');
        });
    });

    describe('valueOf', () => {
        it('should return undefined', () => {
            const value = new NoneValue('Int32');
            expect(value.valueOf()).toBeUndefined();
        });
    });

    describe('equals', () => {
        it('should be equal to another NoneValue', () => {
            const value1 = new NoneValue('Int32');
            const value2 = new NoneValue('Int32');
            expect(value1.equals(value2)).toBe(true);
        });

        it('should be equal to NoneValue with different innerType', () => {
            const value1 = new NoneValue('Int32');
            const value2 = new NoneValue('Utf8');
            expect(value1.equals(value2)).toBe(true);
        });
    });

    describe('compare', () => {
        it('should always return 0 (equal)', () => {
            const value1 = new NoneValue('Int32');
            const value2 = new NoneValue('Int32');
            expect(value1.compare(value2)).toBe(0);
        });
    });

    describe('encode', () => {
        it('should encode as the Option of its inner type with NONE_VALUE', () => {
            const value = new NoneValue('Int32');
            const encoded = value.encode();
            expect(encoded.type).toEqual({Option: 'Int32'});
            expect(encoded.value).toBe(NONE_VALUE);
        });
    });
});
