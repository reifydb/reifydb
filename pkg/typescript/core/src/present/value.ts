// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {NONE_VALUE} from '../constant';
import {ListValue, RecordValue} from '../value';

export interface MissingPresentation {
    text: string;
    italic: boolean;
    muted: boolean;
}

export const NONE_PRESENTATION: MissingPresentation = {
    text: 'none',
    italic: true,
    muted: true,
};

export type ValueRole =
    | 'none'
    | 'boolean'
    | 'number'
    | 'temporal'
    | 'uuid'
    | 'string'
    | 'blob'
    | 'unknown';

const ROLE_BY_TYPE: Record<string, ValueRole> = {
    Bool: 'boolean',
    Int8: 'number',
    Int16: 'number',
    Int32: 'number',
    Int64: 'number',
    Int128: 'number',
    Uint8: 'number',
    Uint16: 'number',
    Uint32: 'number',
    Uint64: 'number',
    Uint128: 'number',
    Float32: 'number',
    Float64: 'number',
    Decimal: 'number',
    Date: 'temporal',
    DateTime: 'temporal',
    Time: 'temporal',
    Duration: 'temporal',
    Uuid4: 'uuid',
    Uuid7: 'uuid',
    IdentityId: 'uuid',
    Utf8: 'string',
    Blob: 'blob',
};

function typeName(value: unknown): string | undefined {
    if (value === null || typeof value !== 'object') return undefined;
    const candidate = (value as {type?: unknown}).type;
    return typeof candidate === 'string' ? candidate : undefined;
}

function isNoneValue(value: unknown): boolean {
    const candidate = value as {isNone?: unknown} | null | undefined;
    return typeof candidate?.isNone === 'function' && (candidate as {isNone(): boolean}).isNone();
}

export function valueTypeName(value: unknown): string | undefined {
    if (value === null || value === undefined) return undefined;
    return typeName(value);
}

export function valueRole(value: unknown): ValueRole {
    if (value === null || value === undefined || value === NONE_VALUE || isNoneValue(value)) return 'none';

    const name = typeName(value);
    if (name !== undefined) {
        return ROLE_BY_TYPE[name] ?? 'unknown';
    }

    switch (typeof value) {
        case 'number':
        case 'bigint':
            return 'number';
        case 'boolean':
            return 'boolean';
        case 'string':
            return 'string';
        default:
            return 'unknown';
    }
}

export function formatValue(value: unknown): string {
    if (value === null || value === undefined || value === NONE_VALUE || isNoneValue(value)) return NONE_PRESENTATION.text;
    if (typeof value === 'bigint') return value.toString();

    if (typeof value === 'object') {
        const name = typeName(value);
        if (name !== undefined || value instanceof ListValue || value instanceof RecordValue) return String(value);
        const json: unknown = 'toJSON' in value && typeof value.toJSON === 'function' ? value.toJSON() : value;
        return typeof json === 'string' ? json : JSON.stringify(json) ?? String(value);
    }

    return String(value);
}
