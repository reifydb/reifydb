// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {transformResult, transformResults} from '../../src/shape/transform';
import {ShapeMismatch} from '../../src/shape/check';
import {Shape} from '../../src/shape/builder';
import {columnsToRows} from '../../src/decoder';
import {NONE_VALUE} from '../../src/constant';
import {Int32Value, Int64Value, NoneValue, Option} from '../../src/value';
import {ResultSet} from '../../src/types';

describe('transformResult with option shapes', () => {
    const primitive = Shape.object({n: Shape.option(Shape.int32())});
    const value = Shape.object({n: Shape.option(Shape.int32Value())});

    it('wraps a value in a Some, coercing under a primitive shape and keeping the Value under a value shape', () => {
        // a value under an option shape must never come back bare or as a None
        const row = {n: new Int32Value(7)};
        const asPrimitive = transformResult(row, primitive);
        expect(asPrimitive.n).toBeInstanceOf(Option);
        expect(asPrimitive.n.unwrap()).toBe(7);
        const asValue = transformResult(row, value);
        expect(asValue.n.unwrap()).toBeInstanceOf(Int32Value);
        expect(asValue.n.unwrap().valueOf()).toBe(7);
    });

    it('turns a null or undefined cell under an option shape into a None typed from the shape, never a Some over nothing', () => {
        const shape = Shape.object({n: Shape.option(Shape.int32())});
        for (const missing of [null, undefined]) {
            const out = transformResult({n: missing}, shape);
            expect(out.n.isNone()).toBe(true);
            expect(out.n.type).toEqual({Option: 'Int32'});
        }
    });

    it('coerces to bigint under a bigint primitive shape inside an option', () => {
        const shape = Shape.object({n: Shape.option(Shape.int64())});
        const out = transformResult({n: new Int64Value(5n)}, shape);
        expect(out.n.unwrap()).toBe(5n);
    });

    it('refuses an option shape holding another option shape', () => {
        // a nested shape has no wire column to match, so it must fail loud
        const nestedPrimitive = Shape.object({n: Shape.option(Shape.option(Shape.int32()))});
        const nestedValue = Shape.object({n: Shape.option(Shape.option(Shape.int32Value()))});
        for (const shape of [nestedPrimitive, nestedValue]) {
            expect(() => transformResult({n: new Int32Value(7)}, shape)).toThrow(ShapeMismatch);
            expect(() => transformResult({n: new NoneValue('Int32')}, shape)).toThrow('a shape cannot hold an optional inside an optional');
        }
    });

    it('turns a none under a single option shape into a None at that level, never a Some', () => {
        // a Some over a none would hand the caller a value that is not there
        for (const shape of [Shape.object({n: Shape.option(Shape.int32())}), Shape.object({n: Shape.option(Shape.int32Value())})]) {
            const out = transformResult({n: new NoneValue('Int32')}, shape);
            expect(out.n.isNone()).toBe(true);
            expect(out.n.type).toEqual({Option: 'Int32'});
        }
    });

    it('handles a depth one option the same way', () => {
        const shape = Shape.object({n: Shape.option(Shape.int32())});
        expect(transformResult({n: new Int32Value(1)}, shape).n.unwrap()).toBe(1);
        const none = transformResult({n: new NoneValue('Int32')}, shape).n;
        expect(none.isNone()).toBe(true);
        expect(none.type).toEqual({Option: 'Int32'});
    });

    it('carries both states of an optional column from the wire through decode into Option values', () => {
        // the marker must become a None and a value a Some, never the other way round
        const result: ResultSet = {
            columns: [{name: 'n', type: {Option: 'Int32'}, payload: [NONE_VALUE, '7']}],
        };
        const [rows] = transformResults([columnsToRows(result.columns)], [Shape.object({n: Shape.option(Shape.int32())})]);
        expect(rows[0].n.isNone()).toBe(true);
        expect(rows[1].n.unwrap()).toBe(7);
    });
});
