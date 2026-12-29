// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Column, ResultSet} from '../types';
import {Type, fixedPointKind, isEnumType, isFixedPointType, isOptionType} from '../value';
import {describeType} from '../value/describe-type';
import {ShapeNode} from '.';
import {widens} from './widen';

export class ShapeMismatch extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'ShapeMismatch';
        Object.setPrototypeOf(this, new.target.prototype);
    }
}

export function checkResults(results: ResultSet[], shapes: readonly ShapeNode[]): void {
    if (shapes.length === 0) {
        return;
    }
    if (results.length !== shapes.length) {
        throw new ShapeMismatch(`expected ${shapes.length} result sets for ${shapes.length} shapes, got ${results.length}`);
    }
    results.forEach((result, i) => checkResult(result.columns, shapes[i]));
}

export function checkResult(columns: Column[], shape: ShapeNode): void {
    if (shape.kind !== 'object') {
        throw new ShapeMismatch(`a result set needs an object shape, got ${shape.kind}`);
    }
    for (const [name, propertyShape] of Object.entries(shape.properties)) {
        const column = columns.find(c => c.name === name);
        if (!column) {
            throw new ShapeMismatch(`column "${name}": expected ${describe(propertyShape)}, missing from result set`);
        }
        if (!matches(propertyShape, column.type)) {
            throw new ShapeMismatch(`column "${name}": expected ${describe(propertyShape)}, got ${describeType(column.type)}`);
        }
    }
}

// A primitive shape decodes every wire type whose value shares its representation, so drift
// inside a family (Int32 read as Float64) is not drift.
const FAMILIES: readonly (readonly string[])[] = [
    ['Bool'],
    ['Int8', 'Int16', 'Int32', 'Int64', 'Int128', 'Uint8', 'Uint16', 'Uint32', 'Uint64', 'Uint128', 'Float32', 'Float64'],
    ['Utf8', 'Decimal', 'Duration', 'Uuid4', 'Uuid7', 'IdentityId'],
    ['Date', 'DateTime', 'Time'],
    ['Blob'],
];

function familyOf(type: string): readonly string[] {
    return FAMILIES.find(family => family.includes(type)) ?? [type];
}

function matches(shape: ShapeNode, type: Type): boolean {
    if (isEnumType(type)) {
        return matches(shape, 'Utf8');
    }
    if (isFixedPointType(type)) {
        const kind = fixedPointKind(type);
        if (shape.kind === 'primitive') return familyOf(shape.type).includes(kind);
        if (shape.kind === 'value') return shape.type === kind;
        return false;
    }
    switch (shape.kind) {
        case 'primitive':
            return typeof type === 'string' && familyOf(shape.type).includes(type);
        case 'value':
            return type === shape.type || widens(shape.type, type);
        case 'option':
            return isOptionType(type) ? matches(shape.inner, type.Option) : matches(shape.inner, type);
        case 'object':
        case 'array':
            return false;
    }
}

function describe(shape: ShapeNode): string {
    switch (shape.kind) {
        case 'primitive':
        case 'value':
            return shape.type;
        case 'option':
            return `Option(${describe(shape.inner)})`;
        case 'object':
        case 'array':
            return shape.kind;
    }
}
