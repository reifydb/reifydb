// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {isOptionType, innerOfOption, BaseType, OptionType, Type} from '../../src/value';

describe('isOptionType', () => {
    it('should return false for BaseType string', () => {
        const baseTypes: BaseType[] = [
            'Blob', 'Bool', 'Decimal', 'Float32', 'Float64',
            'Int8', 'Int16', 'Int32', 'Int64', 'Int128',
            'Uint8', 'Uint16', 'Uint32', 'Uint64', 'Uint128',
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

describe('innerOfOption', () => {
    it('removes exactly one layer, keeping the rest nested', () => {
        expect(innerOfOption({Option: 'Int32'})).toBe('Int32');
        expect(innerOfOption({Option: {Option: 'Int32'}})).toEqual({Option: 'Int32'});
    });
});
