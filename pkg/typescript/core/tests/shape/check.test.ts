// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {ShapeMismatch, checkResult, checkResults} from '../../src/shape/check';
import {Shape} from '../../src/shape/builder';
import {transformResults} from '../../src/shape/transform';
import {columnsToRows} from '../../src/decoder';
import {Column, ResultSet} from '../../src/types';
import {Option} from '../../src/value';

const usersShape = Shape.object({id: Shape.int32(), name: Shape.utf8()});

const users: ResultSet = {
    columns: [
        {name: 'id', type: 'Int32', payload: ['1']},
        {name: 'name', type: 'Utf8', payload: ['alice']},
    ],
};

describe('checkResults', () => {
    it('lets a result set whose columns match the shape decode as before', () => {
        expect(() => checkResults([users], [usersShape])).not.toThrow();
        const rows = transformResults([columnsToRows(users.columns)], [usersShape]);
        expect(rows).toEqual([[{id: 1, name: 'alice'}]]);
    });

    it('throws when a column has a different type, naming the column, expected and actual type', () => {
        const drifted: ResultSet = {
            columns: [
                {name: 'id', type: 'Utf8', payload: ['1']},
                {name: 'name', type: 'Utf8', payload: ['alice']},
            ],
        };
        expect(() => checkResults([drifted], [usersShape])).toThrow(ShapeMismatch);
        expect(() => checkResults([drifted], [usersShape])).toThrow('column "id": expected Int32, got Utf8');
    });

    it('throws when the shape declares a column the result set lacks', () => {
        const withoutName: ResultSet = {columns: [{name: 'id', type: 'Int32', payload: ['1']}]};
        expect(() => checkResults([withoutName], [usersShape])).toThrow(ShapeMismatch);
        expect(() => checkResults([withoutName], [usersShape])).toThrow('column "name": expected Utf8, missing from result set');
    });

    it('throws when an Option column meets a non-optional shape, since None rows would decode as garbage', () => {
        const nullable: ResultSet = {
            columns: [
                {name: 'id', type: {Option: 'Int32'}, payload: ['1']},
                {name: 'name', type: 'Utf8', payload: ['alice']},
            ],
        };
        expect(() => checkResults([nullable], [usersShape])).toThrow(ShapeMismatch);
        expect(() => checkResults([nullable], [usersShape])).toThrow('column "id": expected Int32, got Option(Int32)');
    });

    it('accepts an Option column under an option shape', () => {
        const shape = Shape.object({id: Shape.option(Shape.int32())});
        const nullable: ResultSet = {columns: [{name: 'id', type: {Option: 'Int32'}, payload: ['1']}]};
        expect(() => checkResults([nullable], [shape])).not.toThrow();
    });

    it('accepts a plain column under an option shape, since a batch without nones arrives with the bare inner type', () => {
        const shape = Shape.object({id: Shape.option(Shape.int32())});
        expect(() => checkResults([users], [shape])).not.toThrow();
    });

    it('still checks the inner type when a plain column meets an option shape', () => {
        const shape = Shape.object({name: Shape.option(Shape.int32())});
        expect(() => checkResults([users], [shape])).toThrow(ShapeMismatch);
        expect(() => checkResults([users], [shape])).toThrow('column "name": expected Option(Int32), got Utf8');
    });

    it('accepts an Option(Utf8) shape over a Utf8 subscription result set, the shape a dictionary subject column arrives in', () => {
        const shape = Shape.object({subject: Shape.option(Shape.utf8())});
        const result: Column[] = [{name: 'subject', type: 'Utf8', payload: ['user-1']}];
        expect(() => checkResult(result, shape)).not.toThrow();
        const [rows] = transformResults([columnsToRows(result)], [shape]);
        expect(rows[0].subject).toBeInstanceOf(Option);
        expect(rows[0].subject.isSome()).toBe(true);
        expect(rows[0].subject.unwrap()).toBe('user-1');
    });

    it('checks the inner type of an option shape against an Option column', () => {
        const shape = Shape.object({id: Shape.option(Shape.int32())});
        const drifted: ResultSet = {columns: [{name: 'id', type: {Option: 'Utf8'}, payload: ['1']}]};
        expect(() => checkResults([drifted], [shape])).toThrow('column "id": expected Option(Int32), got Option(Utf8)');
    });

    it('rejects a column with more option layers than the shape, since its nones would decode as garbage', () => {
        const one = Shape.object({id: Shape.option(Shape.int32())});
        const depthTwo: ResultSet = {columns: [{name: 'id', type: {Option: {Option: 'Int32'}}, payload: ['1']}]};
        expect(() => checkResults([depthTwo], [one])).toThrow('column "id": expected Option(Int32), got Option(Option(Int32))');
    });

    it('accepts a column with the same or fewer option layers than the shape, since each missing layer is some', () => {
        const two = Shape.object({id: Shape.option(Shape.option(Shape.int32()))});
        const depthOne: ResultSet = {columns: [{name: 'id', type: {Option: 'Int32'}, payload: ['1']}]};
        const depthTwo: ResultSet = {columns: [{name: 'id', type: {Option: {Option: 'Int32'}}, payload: ['1']}]};
        expect(() => checkResults([depthTwo], [two])).not.toThrow();
        expect(() => checkResults([depthOne], [two])).not.toThrow();
        expect(() => checkResults([users], [two])).not.toThrow();
    });

    it('rejects an Option column whose base type is a sibling under a value shape inside an option', () => {
        const shape = Shape.object({id: Shape.option(Shape.int32Value())});
        const drifted: ResultSet = {columns: [{name: 'id', type: {Option: 'Int64'}, payload: ['1']}]};
        expect(() => checkResults([drifted], [shape])).toThrow('column "id": expected Option(Int32), got Option(Int64)');
    });

    it('ignores a result set column the shape does not mention, since shapes are projections', () => {
        const shape = Shape.object({id: Shape.int32()});
        expect(() => checkResults([users], [shape])).not.toThrow();
    });

    it('throws when there are more result sets than shapes', () => {
        expect(() => checkResults([users, users], [usersShape])).toThrow(ShapeMismatch);
        expect(() => checkResults([users, users], [usersShape])).toThrow('expected 1 result sets for 1 shapes, got 2');
    });

    it('throws when there are fewer result sets than shapes', () => {
        expect(() => checkResults([], [usersShape])).toThrow('expected 1 result sets for 1 shapes, got 0');
    });

    it('ignores every result set when the shapes array is empty, since the caller ignores the output', () => {
        expect(() => checkResults([users, users], [])).not.toThrow();
    });

    it('lets a numeric primitive shape accept every numeric wire type, since the decoder yields a number or bigint for all of them', () => {
        const numeric = ['Int8', 'Int16', 'Int32', 'Int64', 'Int128', 'Uint8', 'Uint16', 'Uint32', 'Uint64', 'Uint128', 'Float32', 'Float64'];
        for (const type of numeric) {
            const result: ResultSet = {columns: [{name: 'n', type: type as Column['type'], payload: ['1']}]};
            expect(() => checkResults([result], [Shape.object({n: Shape.float64()})])).not.toThrow();
            expect(() => checkResults([result], [Shape.object({n: Shape.int64()})])).not.toThrow();
        }
    });

    it('rejects a text column under a numeric primitive shape', () => {
        const text: ResultSet = {columns: [{name: 'n', type: 'Utf8', payload: ['1']}]};
        expect(() => checkResults([text], [Shape.object({n: Shape.float64()})])).toThrow('column "n": expected Float64, got Utf8');
        expect(() => checkResults([text], [Shape.object({n: Shape.int64()})])).toThrow('column "n": expected Int64, got Utf8');
    });

    it('lets text, temporal and boolean shapes accept their own family only', () => {
        const at: ResultSet = {columns: [{name: 'at', type: 'DateTime', payload: ['2024-03-15T14:30:00.123Z']}]};
        expect(() => checkResults([at], [Shape.object({at: Shape.time()})])).not.toThrow();
        expect(() => checkResults([at], [Shape.object({at: Shape.utf8()})])).toThrow('column "at": expected Utf8, got DateTime');
        const label: ResultSet = {columns: [{name: 'label', type: 'Utf8', payload: ['x']}]};
        expect(() => checkResults([label], [Shape.object({label: Shape.decimal()})])).not.toThrow();
        expect(() => checkResults([label], [Shape.object({label: Shape.bool()})])).toThrow('column "label": expected Bool, got Utf8');
    });

    it('lets a value shape accept a narrower numeric type, since the requested type can hold every value of it', () => {
        const shape = Shape.object({id: Shape.int32Value(), name: Shape.utf8Value()});
        expect(() => checkResults([users], [shape])).not.toThrow();
        const wider = Shape.object({id: Shape.int64Value()});
        expect(() => checkResults([users], [wider])).not.toThrow();
    });

    it('rejects a wider numeric type under a value shape, since the requested type would drop range', () => {
        const narrower = Shape.object({id: Shape.int16Value()});
        expect(() => checkResults([users], [narrower])).toThrow('column "id": expected Int16, got Int32');
    });

    it('rejects a value shape whose type crosses a family, since widening never changes what a value means', () => {
        // Both directions: a float target does not accept an integer column even though the two share a
        // family for primitive shapes, and an unsigned target never accepts a signed column.
        expect(() => checkResults([users], [Shape.object({id: Shape.float64Value()})]))
            .toThrow('column "id": expected Float64, got Int32');
        expect(() => checkResults([users], [Shape.object({id: Shape.uint64Value()})]))
            .toThrow('column "id": expected Uint64, got Int32');
        expect(() => checkResults([users], [Shape.object({id: Shape.utf8Value()})]))
            .toThrow('column "id": expected Utf8, got Int32');
    });

    it('takes a signed value shape for an unsigned column only when it is strictly wider, since Uint8 reaches 255', () => {
        const counter: ResultSet = {columns: [{name: 'id', type: 'Uint8', payload: ['255']}]};
        expect(() => checkResults([counter], [Shape.object({id: Shape.int8Value()})]))
            .toThrow('column "id": expected Int8, got Uint8');
        expect(() => checkResults([counter], [Shape.object({id: Shape.int16Value()})])).not.toThrow();
    });

    it('names the result set shape kind when it is not an object, since a result set is a set of named columns', () => {
        expect(() => checkResults([users], [Shape.int32()])).toThrow('a result set needs an object shape, got primitive');
    });

    it('rejects nested object and array shapes, since no column type carries a structure', () => {
        const nested = Shape.object({id: Shape.object({inner: Shape.int32()})});
        expect(() => checkResults([users], [nested])).toThrow('column "id": expected object, got Int32');
        const list = Shape.object({id: Shape.array(Shape.int32())});
        expect(() => checkResults([users], [list])).toThrow('column "id": expected array, got Int32');
    });
});

describe('checkResult', () => {
    it('checks a single result set against a single shape for subscription result sets', () => {
        const columns: Column[] = [{name: 'id', type: 'Int32', payload: ['1']}];
        expect(() => checkResult(columns, Shape.object({id: Shape.int32()}))).not.toThrow();
        expect(() => checkResult(columns, Shape.object({id: Shape.utf8()}))).toThrow('column "id": expected Utf8, got Int32');
    });
});
