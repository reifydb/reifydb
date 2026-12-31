// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Diagnostic, DiagnosticColumn, Fragment} from './types';

export interface ByteRange {
    start: number;
    end: number;
}

export type SourcedFragment =
    | 'None'
    | {Statement: {sourceId: number, range: ByteRange, line: number, column: number}}
    | {Internal: {text: string}};

export interface SourcedDiagnosticValue {
    code: string,
    rql?: string;
    message: string,
    column?: DiagnosticColumn,
    fragment?: SourcedFragment,
    label?: string,
    help?: string,
    notes: Array<string>,
    cause?: SourcedDiagnosticValue,
}

export interface SourcedDiagnostic {
    sources: string[];
    value: SourcedDiagnosticValue;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', {fatal: true});

export function isGraphql(diagnostic: {code: string}): boolean {
    return diagnostic.code.startsWith('GRAPHQL_');
}

export function readDiagnostic(raw: SourcedDiagnostic): Diagnostic {
    const sources = raw.sources.map(source => encoder.encode(source));
    return readValue(raw.value, sources, false);
}

function readValue(value: SourcedDiagnosticValue, sources: Uint8Array[], inGraphql: boolean): Diagnostic {
    const keepsSource = inGraphql || isGraphql(value);
    const {fragment, cause, ...rest} = value;
    const diagnostic: Diagnostic = {...rest};
    const read = readFragment(fragment, sources, keepsSource);
    if (read) {
        diagnostic.fragment = read;
    }
    if (cause) {
        diagnostic.cause = readValue(cause, sources, keepsSource);
    }
    return diagnostic;
}

function readFragment(fragment: SourcedFragment | undefined, sources: Uint8Array[], keepsSource: boolean): Fragment | undefined {
    if (fragment === undefined || fragment === 'None') {
        return undefined;
    }
    if ('Internal' in fragment) {
        return {text: fragment.Internal.text};
    }
    const {sourceId, range, line, column} = fragment.Statement;
    const source = sources[sourceId];
    if (source === undefined) {
        throw new Error(`unknown fragment source id ${sourceId}`);
    }
    if (range.start > range.end || range.end > source.length) {
        throw new Error(`fragment range ${range.start}..${range.end} outside its source`);
    }
    const read: Fragment = {text: decoder.decode(source.subarray(range.start, range.end)), line, column};
    return keepsSource ? {...read, source: decoder.decode(source)} : read;
}
