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

        it('should not be equal to NoneValue with different innerType', () => {
            // A none's inner type is part of its identity, exactly as in Rust.
            const value1 = new NoneValue('Int32');
            const value2 = new NoneValue('Utf8');
            expect(value1.equals(value2)).toBe(false);
        });

        it('should not be equal to a none of another enum', () => {
            // Two enum nones differ by their enum name, not only by the Enum kind.
            expect(new NoneValue({Enum: 'a'}).equals(new NoneValue({Enum: 'b'}))).toBe(false);
        });

        it('should be equal to a none of the same nested type', () => {
            // Structurally equal nested types are separate objects and must still compare equal.
            expect(new NoneValue({List: 'Int32'}).equals(new NoneValue({List: 'Int32'}))).toBe(true);
        });
    });

    describe('compare', () => {
        it('should always return 0 (equal)', () => {
            const value1 = new NoneValue('Int32');
            const value2 = new NoneValue('Int32');
            expect(value1.compare(value2)).toBe(0);
        });

        it('should order nones of different types and flip when swapped', () => {
            // A zero here would make nones of different types sort as duplicates.
            const int32 = new NoneValue('Int32');
            const utf8 = new NoneValue('Utf8');
            expect(int32.compare(utf8)).not.toBe(0);
            expect(utf8.compare(int32)).toBe(-int32.compare(utf8));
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
