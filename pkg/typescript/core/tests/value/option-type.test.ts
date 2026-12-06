// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {isOptionType, unwrapOptionType, optionDepth, innerOfOption, BaseType, OptionType, Type} from '../../src/value';

describe('isOptionType', () => {
    it('should return false for BaseType string', () => {
        const baseTypes: BaseType[] = [
            'Blob', 'Bool', 'Decimal', 'Float32', 'Float64',
            'Int1', 'Int16', 'Int32', 'Int64', 'Int128',
            'Uint1', 'Uint16', 'Uint32', 'Uint64', 'Uint128',
            'Utf8', 'Date', 'DateTime', 'Time', 'Duration',
            'Uuid4', 'Uuid7', 'IdentityId', 'None'
        ];
        for (const t of baseTypes) {
            expect(isOptionType(t)).toBe(false);
        }
    });

    it('should return true for {Option: BaseType}', () => {
        const opt: OptionType = {Option: 'Int32'};
        expect(isOptionType(opt)).toBe(true);
    });

    it('should return true for nested {Option: {Option: BaseType}}', () => {
        const nested: Type = {Option: {Option: 'Int32'}};
        expect(isOptionType(nested)).toBe(true);
    });

    it('should return true for {Option: "Bool"}', () => {
        expect(isOptionType({Option: 'Bool'})).toBe(true);
    });

    it('should return true for {Option: "Utf8"}', () => {
        expect(isOptionType({Option: 'Utf8'})).toBe(true);
    });
});

describe('unwrapOptionType', () => {
    it('should return BaseType unchanged', () => {
        const baseTypes: BaseType[] = [
            'Blob', 'Bool', 'Decimal', 'Float32', 'Float64',
            'Int1', 'Int16', 'Int32', 'Int64', 'Int128',
            'Uint1', 'Uint16', 'Uint32', 'Uint64', 'Uint128',
            'Utf8', 'Date', 'DateTime', 'Time', 'Duration',
            'Uuid4', 'Uuid7', 'IdentityId', 'None'
        ];
        for (const t of baseTypes) {
            expect(unwrapOptionType(t)).toBe(t);
        }
    });

    it('should unwrap {Option: "Int32"} to "Int32"', () => {
        expect(unwrapOptionType({Option: 'Int32'})).toBe('Int32');
    });

    it('should unwrap {Option: "Bool"} to "Bool"', () => {
        expect(unwrapOptionType({Option: 'Bool'})).toBe('Bool');
    });

    it('should unwrap {Option: "Utf8"} to "Utf8"', () => {
        expect(unwrapOptionType({Option: 'Utf8'})).toBe('Utf8');
    });

    it('should recursively unwrap nested {Option: {Option: "Int32"}} to "Int32"', () => {
        expect(unwrapOptionType({Option: {Option: 'Int32'}})).toBe('Int32');
    });

    it('should recursively unwrap deeply nested options', () => {
        const deep: Type = {Option: {Option: {Option: 'Utf8'}}};
        expect(unwrapOptionType(deep)).toBe('Utf8');
    });
});

describe('optionDepth', () => {
    it('is zero for a base type', () => {
        expect(optionDepth('Int32')).toBe(0);
        expect(optionDepth('None')).toBe(0);
    });

    it('counts every Option layer', () => {
        expect(optionDepth({Option: 'Int32'})).toBe(1);
        expect(optionDepth({Option: {Option: 'Int32'}})).toBe(2);
        expect(optionDepth({Option: {Option: {Option: 'Utf8'}}})).toBe(3);
    });
});

describe('innerOfOption', () => {
    it('removes exactly one layer, keeping the rest nested', () => {
        expect(innerOfOption({Option: 'Int32'})).toBe('Int32');
        expect(innerOfOption({Option: {Option: 'Int32'}})).toEqual({Option: 'Int32'});
    });
});
