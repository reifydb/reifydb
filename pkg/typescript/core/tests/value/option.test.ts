// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {Option, Int32Value, NoneValue, Utf8Value, isOption} from '../../src/value';
import {NONE_PRESENTATION} from '../../src/present';
import {ForeignOption, unbrandedOption} from '../foreign-option';

describe('Option', () => {
    describe('state', () => {
        it('a Some is some and not none, a None is none and not some', () => {
            expect(Option.some(1).isSome()).toBe(true);
            expect(Option.some(1).isNone()).toBe(false);
            expect(Option.none('Int32').isSome()).toBe(false);
            expect(Option.none('Int32').isNone()).toBe(true);
        });

        it('a Some over a falsy value is still some', () => {
            expect(Option.some(0).isSome()).toBe(true);
            expect(Option.some('').isSome()).toBe(true);
        });

        it('Option.some over null or undefined throws, pointing at none and from', () => {
            expect(() => Option.some(null)).toThrow('Option.some over null or undefined, use Option.none(inner) or Option.from(value, inner)');
            expect(() => Option.some(undefined)).toThrow('Option.some over null or undefined, use Option.none(inner) or Option.from(value, inner)');
        });

        it('Option.from makes a typed None from null or undefined and a Some from any other value, falsy included', () => {
            expect(Option.from(null, 'Int32').isNone()).toBe(true);
            expect(Option.from(null, 'Int32').type).toEqual({Option: 'Int32'});
            expect(Option.from(undefined, 'Utf8').isNone()).toBe(true);
            expect(Option.from(undefined, 'Utf8').type).toEqual({Option: 'Utf8'});
            expect(Option.from(0, 'Int32').unwrap()).toBe(0);
            expect(Option.from('', 'Utf8').unwrap()).toBe('');
            expect(Option.from(false, 'Bool').unwrap()).toBe(false);
        });
    });

    describe('unwrap', () => {
        it('returns the value of a Some', () => {
            expect(Option.some(7).unwrap()).toBe(7);
        });

        it('throws on a None naming the missing type', () => {
            expect(() => Option.none('Int32').unwrap()).toThrow('unwrap on a None of type Int32');
            expect(() => Option.none({Option: 'Utf8'}).unwrap()).toThrow('unwrap on a None of type Option(Utf8)');
        });

        it('unwrapOr returns the value of a Some and the fallback for a None', () => {
            expect(Option.some(7).unwrapOr(0)).toBe(7);
            expect(Option.none<number>('Int32').unwrapOr(0)).toBe(0);
        });
    });

    describe('map', () => {
        it('applies the function to a Some', () => {
            expect(Option.some(2).map(n => n * 3).unwrap()).toBe(6);
        });

        it('leaves a None as a None of the same missing type without calling the function', () => {
            let called = false;
            const mapped = Option.none<number>('Int32').map(n => {
                called = true;
                return n * 3;
            });
            expect(called).toBe(false);
            expect(mapped.isNone()).toBe(true);
            expect(mapped.type).toEqual({Option: 'Int32'});
        });

        it('maps through every layer of a nested option', () => {
            const nested = Option.some(Option.some(2));
            const mapped = nested.map(inner => inner.map(n => n + 1));
            expect(mapped.unwrap().unwrap()).toBe(3);
            const someNone = Option.some(Option.none<number>('Int32'));
            const mappedNone = someNone.map(inner => inner.map(n => n + 1));
            expect(mappedNone.isSome()).toBe(true);
            expect(mappedNone.unwrap().isNone()).toBe(true);
        });
    });

    describe('type', () => {
        it('wraps the missing type in one Option layer for a None', () => {
            expect(Option.none('Int32').type).toEqual({Option: 'Int32'});
            expect(() => Option.none({Option: 'Int32'} as any).type).toThrow('`Option` cannot hold an optional type');
        });

        it('wraps the type of a Value or nested Option for a Some', () => {
            expect(Option.some(new Int32Value(1)).type).toEqual({Option: 'Int32'});
            expect(() => Option.some(Option.none('Utf8')).type).toThrow('`Option` cannot hold an optional type');
            expect(() => Option.some(Option.some(new Utf8Value('a'))).type).toThrow('`Option` cannot hold an optional type');
        });

        it('throws for a Some over a raw primitive, since no wire type can be read off it', () => {
            expect(() => Option.some(1).type).toThrow('Option.some over a raw number has no wire type');
        });
    });

    describe('isOption', () => {
        it('accepts a Some and a None of this module', () => {
            expect(isOption(Option.some(1))).toBe(true);
            expect(isOption(Option.none('Int32'))).toBe(true);
        });

        it('accepts an Option from another copy of the module, which instanceof would reject', () => {
            const foreign = ForeignOption.some(1);
            expect(foreign instanceof Option).toBe(false);
            expect(isOption(foreign)).toBe(true);
            expect(isOption(ForeignOption.none('Int32'))).toBe(true);
        });

        it('rejects a NoneValue, a plain object, an unbranded look-alike and non-objects', () => {
            expect(isOption(new NoneValue('Int32'))).toBe(false);
            expect(isOption({})).toBe(false);
            expect(isOption({some: true, value: 1})).toBe(false);
            expect(isOption(unbrandedOption(1))).toBe(false);
            expect(isOption({[Symbol.for('reifydb.option')]: 1})).toBe(false);
            expect(isOption(null)).toBe(false);
            expect(isOption(undefined)).toBe(false);
            expect(isOption(1)).toBe(false);
            expect(isOption('some')).toBe(false);
        });
    });

    describe('presentation', () => {
        it('toString shows the value of a Some and the shared none text for a None', () => {
            expect(Option.some(7).toString()).toBe('7');
            expect(Option.some(new Utf8Value('hi')).toString()).toBe('hi');
            expect(Option.none('Int32').toString()).toBe(NONE_PRESENTATION.text);
            expect(Option.some(Option.none('Int32')).toString()).toBe(NONE_PRESENTATION.text);
            expect(`${Option.some(Option.some(3))}`).toBe('3');
        });

        it('toJSON yields the value of a Some and null for a None, nesting through layers', () => {
            expect(Option.some(7).toJSON()).toBe(7);
            expect(Option.none('Int32').toJSON()).toBeNull();
            expect(JSON.stringify({a: Option.some(Option.none('Int32')), b: Option.some(Option.some(2))})).toBe('{"a":null,"b":2}');
            expect(Option.some(new Int32Value(5)).toJSON()).toBe('5');
            expect(JSON.stringify(Option.some(new Int32Value(5)))).toBe('"5"');
            expect(JSON.stringify(Option.some(Option.some(new NoneValue('Int32'))))).toBe('null');
        });
    });
});
