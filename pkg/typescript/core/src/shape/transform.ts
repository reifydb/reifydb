// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {ShapeNode} from '.';
import {ShapeMismatch} from './check';
import {shapeType} from './type';
import {widen} from './widen';
import {DurationValue, NoneValue, Option, TimeValue} from '../value';
import {TypedResults} from '../types';

export function transformResults<const S extends readonly ShapeNode[]>(
    results: any[][],
    shapes: S
): TypedResults<S> {
    const transformed: any[][] = results.map((result: any[], resultIndex: number) => {
        const resultShape = shapes[resultIndex];
        if (!resultShape) {
            return result;
        }
        return result.map((row: any) => transformResult(row, resultShape));
    });
    return transformed as TypedResults<S>;
}

export function transformResult(row: any, resultShape: any): any {
    if (resultShape && resultShape.kind === 'object' && resultShape.properties) {
        const transformedRow: any = {};
        for (const [key, value] of Object.entries(row)) {
            const propertyShape = resultShape.properties[key];
            if (propertyShape && propertyShape.kind === 'primitive') {
                transformedRow[key] = toPrimitive(value, propertyShape.type);
            } else if (propertyShape && propertyShape.kind === 'value') {
                transformedRow[key] = widen(value, propertyShape.type);
            } else {
                transformedRow[key] = propertyShape ? transformResult(value, propertyShape) : value;
            }
        }
        return transformedRow;
    }

    if (resultShape && resultShape.kind === 'primitive') {
        return toPrimitive(row, resultShape.type);
    }

    if (resultShape && resultShape.kind === 'value') {
        return widen(row, resultShape.type);
    }

    if (resultShape && resultShape.kind === 'array') {
        if (Array.isArray(row)) {
            return row.map((item: any) => transformResult(item, resultShape.items));
        }
        return row;
    }

    if (resultShape && resultShape.kind === 'option') {
        if (resultShape.inner.kind === 'option') {
            throw new ShapeMismatch('a shape cannot hold an optional inside an optional');
        }
        if (row === null || row === undefined) {
            return Option.none(shapeType(resultShape.inner));
        }
        if (row instanceof NoneValue) {
            return Option.none(row.innerType);
        }
        return Option.some(transformResult(row, resultShape.inner));
    }

    return row;
}

function toPrimitive(value: any, valueType: string): any {
    if (value instanceof DurationValue || value instanceof TimeValue) {
        return value.toString();
    }
    if (value && typeof value === 'object' && typeof value.valueOf === 'function') {
        return coerceToPrimitiveType(value.valueOf(), valueType);
    }
    return coerceToPrimitiveType(value, valueType);
}

function coerceToPrimitiveType(value: any, valueType: string): any {
    if (value === undefined || value === null) {
        return value;
    }

    const bigintTypes = ['Int64', 'Int128', 'Uint64', 'Uint128'];
    if (bigintTypes.includes(valueType)) {
        if (typeof value === 'bigint') {
            return value;
        }
        if (typeof value === 'number') {
            return BigInt(Math.trunc(value));
        }
        if (typeof value === 'string') {
            return BigInt(value);
        }
    }

    return value;
}
