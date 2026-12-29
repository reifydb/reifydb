// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
export interface PrimitiveShapeNode<T extends string = string> {
    kind: 'primitive';
    type: T;
}

export interface ObjectShapeNode<P extends Record<string, ShapeNode> = Record<string, ShapeNode>> {
    kind: 'object';
    properties: P;
}

export interface ArrayShapeNode<T extends ShapeNode = ShapeNode> {
    kind: 'array';
    items: T;
}

export interface OptionShapeNode<T extends ShapeNode = ShapeNode> {
    kind: 'option';
    inner: T;
}

export interface ValueShapeNode<T extends string = string> {
    kind: 'value';
    type: T;
}

export type ShapeNode =
    | PrimitiveShapeNode
    | ObjectShapeNode
    | ArrayShapeNode
    | OptionShapeNode
    | ValueShapeNode;

export type {
    PrimitiveToTS,
    PrimitiveToValue,
    InferShape,
    InferShapes

} from './inference';

export {
    ShapeBuilder,
    Shape
} from './builder';

export {
    parseValue
} from './parser';

export {
    validateShape
} from './validator';

export {
    transformResults,
    transformResult
} from './transform';

export {
    ShapeMismatch,
    checkResults,
    checkResult
} from './check';
