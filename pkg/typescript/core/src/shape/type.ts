// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {ShapeNode} from '.';
import {ShapeMismatch} from './check';
import {Type, isOptionType} from '../value';

export function shapeType(shape: ShapeNode): Type {
    switch (shape.kind) {
        case 'primitive':
        case 'value':
            return shape.type as Type;
        case 'option': {
            const inner = shapeType(shape.inner);
            if (isOptionType(inner)) {
                throw new ShapeMismatch('a shape cannot hold an optional inside an optional');
            }
            return {Option: inner};
        }
        case 'object':
        case 'array':
            throw new ShapeMismatch(`a ${shape.kind} shape has no wire type`);
    }
}
