// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
export {BlobValue} from './blob';
export {BoolValue} from './bool';
export {DateValue} from './date';
export {DateTimeValue} from './datetime';
export {DecimalValue} from './decimal';
export {DigestValue, digestType, digestTypeName} from './digest';
export {
    DECIMAL_DEFAULT_SCALE, FIXED_POINT_MAX_PRECISION, FIXED_POINT_NARROW_PRECISION,
    decimalType, fixedPointKind, fixedPointPrecision, fixedPointScale, fixedPointType, fixedPointTypeName,
    isFixedPointType,
} from './fixed-point';
export {Float32Value} from './float32';
export {Float64Value} from './float64';
export {Int8Value} from './int8';
export {Int16Value} from './int16';
export {Int32Value} from './int32';
export {Int64Value} from './int64';
export {Int128Value} from './int128';
export {DurationValue} from './duration';
export {TimeValue} from './time';
export {Uint8Value} from './uint8';
export {Uint16Value} from './uint16';
export {Uint32Value} from './uint32';
export {Uint64Value} from './uint64';
export {Uint128Value} from './uint128';
export {NoneValue} from './none';
export {Option, isOption} from './option';
export {Utf8Value} from './utf8';
export {EnumVariant} from './enum-variant';
export {Uuid4Value} from './uuid4';
export {Uuid7Value} from './uuid7';
export {IdentityIdValue} from './identityid';
export {ListValue} from './list';
export {RecordValue} from './record';
export {describeType} from './describe-type';
export type {WireType} from './wire-type';
export {typeToWire, typeFromWire, columnsFromWire, resultsFromWire, envelopeToColumns, envelopesToResults} from './wire-type';

export type BaseType =
    | "Blob"
    | "Bool"
    | "Decimal"
    | "Float32" | "Float64"
    | "Int8" | "Int16" | "Int32" | "Int64" | "Int128"
    | "Uint8" | "Uint16" | "Uint32" | "Uint64" | "Uint128"
    | "Utf8"
    | "Date" | "DateTime" | "Time" | "Duration"
    | "Uuid4" | "Uuid7"
    | "IdentityId";

export interface OptionType { Option: Exclude<Type, OptionType> }
export type DigestInnerType =
    | "Float32" | "Float64"
    | "Int8" | "Int16" | "Int32" | "Int64" | "Int128"
    | "Uint8" | "Uint16" | "Uint32" | "Uint64" | "Uint128"
    | "Duration";

export interface DigestType { Digest: { inner: DigestInnerType; accuracy: number } }
export type FixedPointKind = "Decimal";
export interface DecimalType { Decimal: { precision: number; scale: number } }
export type FixedPointType = DecimalType;
export interface RecordField { name: string; type: Type }
export interface ListType { List: Type }
export interface RecordType { Record: RecordField[] }
export interface EnumType { Enum: string }
export interface TupleType { Tuple: Type[] }
export interface DictionaryIdType { DictionaryId: Type }
export type Type = BaseType | OptionType | DigestType | FixedPointType | ListType | RecordType | EnumType | TupleType | DictionaryIdType;

export function isEnumType(t: Type): t is EnumType {
    return typeof t === 'object' && t !== null && 'Enum' in t;
}

export function isOptionType(t: Type): t is OptionType {
    return typeof t === 'object' && t !== null && 'Option' in t;
}

export function isDigestType(t: Type): t is DigestType {
    return typeof t === 'object' && t !== null && 'Digest' in t;
}

export function isListType(t: Type): t is ListType {
    return typeof t === 'object' && t !== null && 'List' in t;
}

export function isRecordType(t: Type): t is RecordType {
    return typeof t === 'object' && t !== null && 'Record' in t;
}

export function isTupleType(t: Type): t is TupleType {
    return typeof t === 'object' && t !== null && 'Tuple' in t;
}

export function isDictionaryIdType(t: Type): t is DictionaryIdType {
    return typeof t === 'object' && t !== null && 'DictionaryId' in t;
}

export function innerOfOption(t: OptionType): Type {
    return t.Option;
}

/** A wire cell: a JSON bool for Bool, a plain string for every other scalar type, or a real JSON array/object for List/Record. */
export type WireCellValue = string | boolean | WireCellValue[] | {[key: string]: WireCellValue};

export interface TypeValuePair {
    type: Type;
    value: WireCellValue;
}

export abstract class Value {
    abstract readonly type: Type;

    public abstract encode(): TypeValuePair;
    public abstract equals(other: Value): boolean;
}
