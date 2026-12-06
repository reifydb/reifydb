// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {
    BlobValue, BoolValue, DateValue, DateTimeValue, DecimalValue,
    Float32Value, Float64Value,
    Int1Value, Int16Value, Int32Value, Int64Value, Int128Value,
    DurationValue, TimeValue,
    Uint1Value, Uint16Value, Uint32Value, Uint64Value, Uint128Value,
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
    Float32: number;
    Float64: number;
    Int1: number;
    Int16: number;
    Int32: number;
    Int64: bigint;
    Int128: bigint;
    Uint1: number;
    Uint16: number;
    Uint32: number;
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
    Boolean: BoolValue;
    Decimal: DecimalValue;
    Float32: Float32Value;
    Float64: Float64Value;
    Int1: Int1Value;
    Int16: Int16Value;
    Int32: Int32Value;
    Int64: Int64Value;
    Int128: Int128Value;
    Uint1: Uint1Value;
    Uint16: Uint16Value;
    Uint32: Uint32Value;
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
