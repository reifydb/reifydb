// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {
    BlobValue, BooleanValue, DateValue, DateTimeValue, DecimalValue,
    Float4Value, Float64Value,
    Int1Value, Int2Value, Int4Value, Int64Value, Int128Value,
    DurationValue, TimeValue,
    Uint1Value, Uint2Value, Uint4Value, Uint64Value, Uint128Value,
    NoneValue, Utf8Value,
    Uuid4Value, Uuid7Value, IdentityIdValue,
    Option, BaseType
} from '../value';
import {
    PrimitiveShapeNode, ObjectShapeNode, ArrayShapeNode,
    OptionShapeNode, ValueShapeNode, ShapeNode
} from '.';

export interface PrimitiveTSMap {
    Blob: Uint8Array;
    Boolean: boolean;
    Decimal: string;
    Float4: number;
    Float64: number;
    Int1: number;
    Int2: number;
    Int4: number;
    Int64: bigint;
    Int128: bigint;
    Uint1: number;
    Uint2: number;
    Uint4: number;
    Uint64: bigint;
    Uint128: bigint;
    Utf8: string;
    Date: Date;
    DateTime: Date;
    Time: string;
    Duration: string;
    Uuid4: string;
    Uuid7: string;
    None: undefined;
    IdentityId: string;
}

export interface PrimitiveValueMap {
    Blob: BlobValue;
    Boolean: BooleanValue;
    Decimal: DecimalValue;
    Float4: Float4Value;
    Float64: Float64Value;
    Int1: Int1Value;
    Int2: Int2Value;
    Int4: Int4Value;
    Int64: Int64Value;
    Int128: Int128Value;
    Uint1: Uint1Value;
    Uint2: Uint2Value;
    Uint4: Uint4Value;
    Uint64: Uint64Value;
    Uint128: Uint128Value;
    Utf8: Utf8Value;
    Date: DateValue;
    DateTime: DateTimeValue;
    Time: TimeValue;
    Duration: DurationValue;
    Uuid4: Uuid4Value;
    Uuid7: Uuid7Value;
    None: NoneValue;
    IdentityId: IdentityIdValue;
}

export type PrimitiveToTS<T extends BaseType> = PrimitiveTSMap[T];

export type PrimitiveToValue<T extends BaseType> = PrimitiveValueMap[T];

export type CamelCase<S extends string> =
    S extends `${infer Head}_${infer Tail}`
        ? `${Head}${Capitalize<CamelCase<Tail>>}`
        : S;

export type InferShape<S> =
    S extends PrimitiveShapeNode<infer T> ? T extends BaseType ? PrimitiveToTS<T> : never :
        S extends ValueShapeNode<infer T> ? T extends BaseType ? PrimitiveToValue<T> : never :
            S extends ObjectShapeNode<infer P> ? { [K in keyof P as CamelCase<K & string>]: InferShape<P[K]> } :
                S extends ArrayShapeNode<infer T> ? InferShape<T>[] :
                    S extends OptionShapeNode<infer T> ? Option<InferShape<T>> :
                        never;

export type InferShapes<S extends readonly ShapeNode[]> = {
    [K in keyof S]: InferShape<S[K]>[]
};
