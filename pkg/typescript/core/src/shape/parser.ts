// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {
    BlobValue, BoolValue, DateValue, DateTimeValue, DecimalValue,
    Float32Value, Float64Value,
    Int8Value, Int16Value, Int32Value, Int64Value, Int128Value,
    DurationValue, TimeValue,
    Uint8Value, Uint16Value, Uint32Value, Uint64Value, Uint128Value,
    NoneValue, Utf8Value,
    Uuid4Value, Uuid7Value, IdentityIdValue,
    Option, BaseType, isOption
} from '../value';
import {ShapeNode} from '.';
import {PrimitiveToValue} from './inference';
import {shapeType} from './type';

function createValueInstance<T extends BaseType>(type: T, value: any): PrimitiveToValue<T> {
    switch (type) {
        case 'Blob':
            return new BlobValue(value) as PrimitiveToValue<T>;
        case 'Bool':
            return new BoolValue(value) as PrimitiveToValue<T>;
        case 'Float32':
            return new Float32Value(value) as PrimitiveToValue<T>;
        case 'Float64':
            return new Float64Value(value) as PrimitiveToValue<T>;
        case 'Int8':
            return new Int8Value(value) as PrimitiveToValue<T>;
        case 'Int16':
            return new Int16Value(value) as PrimitiveToValue<T>;
        case 'Int32':
            return new Int32Value(value) as PrimitiveToValue<T>;
        case 'Int64':
            return new Int64Value(value) as PrimitiveToValue<T>;
        case 'Int128':
            return new Int128Value(value) as PrimitiveToValue<T>;
        case 'Uint8':
            return new Uint8Value(value) as PrimitiveToValue<T>;
        case 'Uint16':
            return new Uint16Value(value) as PrimitiveToValue<T>;
        case 'Uint32':
            return new Uint32Value(value) as PrimitiveToValue<T>;
        case 'Uint64':
            return new Uint64Value(value) as PrimitiveToValue<T>;
        case 'Uint128':
            return new Uint128Value(value) as PrimitiveToValue<T>;
        case 'Utf8':
            return new Utf8Value(value) as PrimitiveToValue<T>;
        case 'Date':
            return new DateValue(value) as PrimitiveToValue<T>;
        case 'DateTime':
            return new DateTimeValue(value) as PrimitiveToValue<T>;
        case 'Time':
            return new TimeValue(value) as PrimitiveToValue<T>;
        case 'Duration':
            return new DurationValue(value) as PrimitiveToValue<T>;
        case 'Uuid4':
            return new Uuid4Value(value) as PrimitiveToValue<T>;
        case 'Uuid7':
            return new Uuid7Value(value) as PrimitiveToValue<T>;
        case 'Decimal':
            return new DecimalValue(value) as PrimitiveToValue<T>;
        case 'IdentityId':
            return new IdentityIdValue(value) as PrimitiveToValue<T>;
        case 'None':
            return new NoneValue() as PrimitiveToValue<T>;
        default:
            throw new Error(`Unknown type: ${type}`);
    }
}

export function parseValue(shape: ShapeNode, value: any): any {
    if (shape.kind === 'primitive') {
        if (value === null || value === undefined) {
            return undefined;
        }
        return createValueInstance(shape.type as BaseType, value);
    }

    if (shape.kind === 'object') {
        if (value === null || value === undefined) {
            return undefined;
        }
        const result: Record<string, any> = {};
        for (const [key, propShape] of Object.entries(shape.properties)) {
            result[key] = parseValue(propShape, value[key]);
        }
        return result;
    }

    if (shape.kind === 'array') {
        if (!Array.isArray(value)) {
            return [];
        }
        return value.map(item => parseValue(shape.items, item));
    }

    if (shape.kind === 'option') {
        if (value === null || value === undefined) {
            return Option.none(shapeType(shape.inner));
        }
        if (isOption(value)) {
            return value.map(item => parseValue(shape.inner, item));
        }
        return Option.some(parseValue(shape.inner, value));
    }

    if (shape.kind === 'value') {
        if (value === null || value === undefined) {
            return undefined;
        }
        return createValueInstance(shape.type as BaseType, value);
    }

    throw new Error(`Unknown shape kind: ${(shape as any).kind}`);
}
