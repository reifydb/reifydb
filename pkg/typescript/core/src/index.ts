// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
export {NONE_VALUE, ROW_NUMBER_KEY, noneMarker} from './constant';
export {decode, columnsToRows} from './decoder';
export {encodeValue, encodeParams} from './encoder';
export {TYPE_CODE, typeNameFromCode} from './type-code';
export type {TypeName} from './type-code';
export * from './shape'
export * from './present';
export * from './syntax';
export * from './value';
export type {
    Params,
    ResultSet,
    DiagnosticColumn,
    Fragment,
    Diagnostic,
    Column,
    ErrorResponse,
    TypedResults,
    TypedResult,
} from './types';
export {
    ReifyError,
    asTypedResults
} from './types';
export type {SourcedDiagnostic, SourcedDiagnosticValue, SourcedFragment, ByteRange} from './diagnostic';
export {isGraphql, readDiagnostic} from './diagnostic';

