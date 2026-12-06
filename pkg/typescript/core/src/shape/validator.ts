// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, isOption} from '../value';
import {ShapeNode} from '.';

export function validateShape(shape: ShapeNode, value: any): boolean {
    if (shape.kind === 'primitive') {
        const objectType = shape.type as Type;
        if (value === null || value === undefined) {
            return objectType === 'None';
        }

        switch (objectType) {
            case 'Bool':
                return typeof value === 'boolean';
            case 'Float32':
            case 'Float64':
            case 'Int1':
            case 'Int16':
            case 'Int32':
                return typeof value === 'number';
            case 'Int64':
            case 'Int128':
            case 'Uint64':
            case 'Uint128':
                return typeof value === 'bigint' || typeof value === 'number';
            case 'Uint1':
            case 'Uint16':
            case 'Uint32':
                return typeof value === 'number' && value >= 0;
            case 'Utf8':
            case 'Time':
            case 'Duration':
            case 'Uuid4':
            case 'Uuid7':
                return typeof value === 'string';
            case 'Date':
            case 'DateTime':
                return value instanceof Date || typeof value === 'string';
            case 'Blob':
                return value instanceof Uint8Array || value instanceof ArrayBuffer;
            case 'None':
                return value === undefined;
            default:
                return false;
        }
    }

    if (shape.kind === 'object') {
        if (typeof value !== 'object' || value === null) {
            return false;
        }
        for (const [key, propShape] of Object.entries(shape.properties)) {
            if (!validateShape(propShape, value[key])) {
                return false;
            }
        }
        return true;
    }

    if (shape.kind === 'array') {
        if (!Array.isArray(value)) {
            return false;
        }
        return value.every(item => validateShape(shape.items, item));
    }

    if (shape.kind === 'option') {
        if (!isOption(value)) {
            return false;
        }
        return value.isNone() || validateShape(shape.inner, value.unwrap());
    }

    if (shape.kind === 'value') {
        if (value === null || value === undefined) {
            return shape.type === 'None';
        }
        if (typeof value === 'object' && value !== null && 'type' in value && 'encode' in value) {
            return value.type === shape.type;
        }
        return false;
    }

    return false;
}
