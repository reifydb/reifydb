// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {
    PrimitiveShapeNode, ObjectShapeNode, ArrayShapeNode,
    OptionShapeNode, ValueShapeNode, ShapeNode
} from '.';

export class ShapeBuilder {

    static blob(): PrimitiveShapeNode<'Blob'> {
        return {kind: 'primitive', type: 'Blob'};
    }

    static bool(): PrimitiveShapeNode<'Bool'> {
        return {kind: 'primitive', type: 'Bool'};
    }

    static bool(): PrimitiveShapeNode<'Bool'> {
        return {kind: 'primitive', type: 'Bool'};
    }

    static decimal(): PrimitiveShapeNode<'Decimal'> {
        return {kind: 'primitive', type: 'Decimal'};
    }

    static float32(): PrimitiveShapeNode<'Float32'> {
        return {kind: 'primitive', type: 'Float32'};
    }

    static float64(): PrimitiveShapeNode<'Float64'> {
        return {kind: 'primitive', type: 'Float64'};
    }

    static float(): PrimitiveShapeNode<'Float64'> {
        return {kind: 'primitive', type: 'Float64'};
    }

    static double(): PrimitiveShapeNode<'Float64'> {
        return {kind: 'primitive', type: 'Float64'};
    }

    static int1(): PrimitiveShapeNode<'Int1'> {
        return {kind: 'primitive', type: 'Int1'};
    }

    static int16(): PrimitiveShapeNode<'Int16'> {
        return {kind: 'primitive', type: 'Int16'};
    }

    static int32(): PrimitiveShapeNode<'Int32'> {
        return {kind: 'primitive', type: 'Int32'};
    }

    static int64(): PrimitiveShapeNode<'Int64'> {
        return {kind: 'primitive', type: 'Int64'};
    }

    static int128(): PrimitiveShapeNode<'Int128'> {
        return {kind: 'primitive', type: 'Int128'};
    }

    static int(): PrimitiveShapeNode<'Int32'> {
        return {kind: 'primitive', type: 'Int32'};
    }

    static bigint(): PrimitiveShapeNode<'Int64'> {
        return {kind: 'primitive', type: 'Int64'};
    }

    static uint1(): PrimitiveShapeNode<'Uint1'> {
        return {kind: 'primitive', type: 'Uint1'};
    }

    static uint16(): PrimitiveShapeNode<'Uint16'> {
        return {kind: 'primitive', type: 'Uint16'};
    }

    static uint32(): PrimitiveShapeNode<'Uint32'> {
        return {kind: 'primitive', type: 'Uint32'};
    }

    static uint64(): PrimitiveShapeNode<'Uint64'> {
        return {kind: 'primitive', type: 'Uint64'};
    }

    static uint128(): PrimitiveShapeNode<'Uint128'> {
        return {kind: 'primitive', type: 'Uint128'};
    }

    static utf8(): PrimitiveShapeNode<'Utf8'> {
        return {kind: 'primitive', type: 'Utf8'};
    }

    static string(): PrimitiveShapeNode<'Utf8'> {
        return {kind: 'primitive', type: 'Utf8'};
    }

    static date(): PrimitiveShapeNode<'Date'> {
        return {kind: 'primitive', type: 'Date'};
    }

    static datetime(): PrimitiveShapeNode<'DateTime'> {
        return {kind: 'primitive', type: 'DateTime'};
    }

    static time(): PrimitiveShapeNode<'Time'> {
        return {kind: 'primitive', type: 'Time'};
    }

    static duration(): PrimitiveShapeNode<'Duration'> {
        return {kind: 'primitive', type: 'Duration'};
    }

    static uuid4(): PrimitiveShapeNode<'Uuid4'> {
        return {kind: 'primitive', type: 'Uuid4'};
    }

    static uuid7(): PrimitiveShapeNode<'Uuid7'> {
        return {kind: 'primitive', type: 'Uuid7'};
    }

    static uuid(): PrimitiveShapeNode<'Uuid7'> {
        return {kind: 'primitive', type: 'Uuid7'};
    }

    static none(): PrimitiveShapeNode<'None'> {
        return {kind: 'primitive', type: 'None'};
    }

    static identityid(): PrimitiveShapeNode<'IdentityId'> {
        return {kind: 'primitive', type: 'IdentityId'};
    }

    static object<P extends Record<string, ShapeNode>>(properties: P): ObjectShapeNode<P> {
        return {kind: 'object', properties};
    }

    static array<T extends ShapeNode>(items: T): ArrayShapeNode<T> {
        return {kind: 'array', items};
    }

    static option<T extends ShapeNode>(inner: T): OptionShapeNode<T> {
        return {kind: 'option', inner};
    }

    static number(): PrimitiveShapeNode<'Float64'> {
        return {kind: 'primitive', type: 'Float64'};
    }

    static booleanValue(): ValueShapeNode<'Bool'> {
        return {kind: 'value', type: 'Bool'};
    }

    static decimalValue(): ValueShapeNode<'Decimal'> {
        return {kind: 'value', type: 'Decimal'};
    }

    static int1Value(): ValueShapeNode<'Int1'> {
        return {kind: 'value', type: 'Int1'};
    }

    static int16Value(): ValueShapeNode<'Int16'> {
        return {kind: 'value', type: 'Int16'};
    }

    static int32Value(): ValueShapeNode<'Int32'> {
        return {kind: 'value', type: 'Int32'};
    }

    static int64Value(): ValueShapeNode<'Int64'> {
        return {kind: 'value', type: 'Int64'};
    }

    static int128Value(): ValueShapeNode<'Int128'> {
        return {kind: 'value', type: 'Int128'};
    }

    static uint1Value(): ValueShapeNode<'Uint1'> {
        return {kind: 'value', type: 'Uint1'};
    }

    static uint16Value(): ValueShapeNode<'Uint16'> {
        return {kind: 'value', type: 'Uint16'};
    }

    static uint32Value(): ValueShapeNode<'Uint32'> {
        return {kind: 'value', type: 'Uint32'};
    }

    static uint64Value(): ValueShapeNode<'Uint64'> {
        return {kind: 'value', type: 'Uint64'};
    }

    static uint128Value(): ValueShapeNode<'Uint128'> {
        return {kind: 'value', type: 'Uint128'};
    }

    static float32Value(): ValueShapeNode<'Float32'> {
        return {kind: 'value', type: 'Float32'};
    }

    static float64Value(): ValueShapeNode<'Float64'> {
        return {kind: 'value', type: 'Float64'};
    }

    static utf8Value(): ValueShapeNode<'Utf8'> {
        return {kind: 'value', type: 'Utf8'};
    }

    static dateValue(): ValueShapeNode<'Date'> {
        return {kind: 'value', type: 'Date'};
    }

    static dateTimeValue(): ValueShapeNode<'DateTime'> {
        return {kind: 'value', type: 'DateTime'};
    }

    static timeValue(): ValueShapeNode<'Time'> {
        return {kind: 'value', type: 'Time'};
    }

    static durationValue(): ValueShapeNode<'Duration'> {
        return {kind: 'value', type: 'Duration'};
    }

    static uuid4Value(): ValueShapeNode<'Uuid4'> {
        return {kind: 'value', type: 'Uuid4'};
    }

    static uuid7Value(): ValueShapeNode<'Uuid7'> {
        return {kind: 'value', type: 'Uuid7'};
    }

    static noneValue(): ValueShapeNode<'None'> {
        return {kind: 'value', type: 'None'};
    }

    static blobValue(): ValueShapeNode<'Blob'> {
        return {kind: 'value', type: 'Blob'};
    }

    static identityIdValue(): ValueShapeNode<'IdentityId'> {
        return {kind: 'value', type: 'IdentityId'};
    }
}

export const Shape = ShapeBuilder;
