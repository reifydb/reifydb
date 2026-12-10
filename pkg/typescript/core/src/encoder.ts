// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {NONE_VALUE} from "./constant";
import {NoneValue, TypeValuePair, WireCellValue, WireType, isOption, isOptionType, typeToWire} from "./value";

function refuseNestedOption(pair: TypeValuePair, name: string): TypeValuePair {
    if (isOptionType(pair.type) && isOptionType(pair.type.Option)) {
        throw new Error(`parameter ${name}: \`Option\` cannot hold an optional type`);
    }
    return pair;
}

export function encodeValue(value: any, name: string = '$1'): TypeValuePair {

    if (value === null || value === undefined) {
        throw new Error(`parameter ${name} is null or undefined, use Option.none(inner)`);
    }

    if (isOption(value)) {
        if (value.isNone()) {
            return refuseNestedOption({ type: value.type, value: NONE_VALUE }, name);
        }
        const inner = encodeValue(value.unwrap(), name);
        if (isOptionType(inner.type)) {
            throw new Error(`parameter ${name}: \`Option\` cannot hold an optional type`);
        }
        return { type: { Option: inner.type }, value: inner.value };
    }

    if (value && typeof value === 'object' && 'encode' in value && typeof value.encode === 'function') {
        return refuseNestedOption(value.encode(), name);
    }

    if (Array.isArray(value)) {
        if (value.length === 0) {
            throw new Error(`parameter ${name} is an empty array with no element type to infer, use new ListValue([], elementType)`);
        }
        const items = value.map((item, i) => encodeValue(item, `${name}[${i}]`));
        return {
            type: {List: items[0].type},
            value: items.map(item => item.value),
        };
    }

    if (typeof value === 'boolean') {
        return { type: 'Bool', value: value.toString() };
    }

    if (typeof value === 'number') {
        if (Number.isInteger(value)) {
            // Choose appropriate integer type based on value range
            if (value >= -128 && value <= 127) {
                return { type: 'Int8', value: value.toString() };
            } else if (value >= -32768 && value <= 32767) {
                return { type: 'Int16', value: value.toString() };
            } else if (value >= -2147483648 && value <= 2147483647) {
                return { type: 'Int32', value: value.toString() };
            } else {
                return { type: 'Int64', value: value.toString() };
            }
        } else {
            // Floating point number
            return { type: 'Float64', value: value.toString() };
        }
    }

    if (typeof value === 'string') {
        if (/^[0-9a-f]{8}-[0-9a-f]{4}-[47][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value)) {
            const version = value[14];
            if (version === '4') {
                return { type: 'Uuid4', value: value };
            } else if (version === '7') {
                return { type: 'Uuid7', value: value };
            }
        }
        return { type: 'Utf8', value: value };
    }

    if (typeof value === 'bigint') {
        if (value >= BigInt(0)) {
            if (value <= BigInt(255)) {
                return { type: 'Uint8', value: value.toString() };
            } else if (value <= BigInt(65535)) {
                return { type: 'Uint16', value: value.toString() };
            } else if (value <= BigInt(4294967295)) {
                return { type: 'Uint32', value: value.toString() };
            } else if (value <= BigInt('18446744073709551615')) {
                return { type: 'Uint64', value: value.toString() };
            } else {
                return { type: 'Uint128', value: value.toString() };
            }
        } else {
            if (value >= BigInt('-9223372036854775808')) {
                return { type: 'Int64', value: value.toString() };
            } else {
                return { type: 'Int128', value: value.toString() };
            }
        }
    }

    if (value instanceof Date) {
        return { type: 'DateTime', value: value.toISOString() };
    }


    if (value instanceof Uint8Array) {
        const hex = Array.from(value)
            .map(b => b.toString(16).padStart(2, '0'))
            .join('');
        return { type: 'Blob', value: '0x' + hex };
    }

    if (value instanceof ArrayBuffer) {
        const uint8Array = new Uint8Array(value);
        const hex = Array.from(uint8Array)
            .map(b => b.toString(16).padStart(2, '0'))
            .join('');
        return { type: 'Blob', value: '0x' + hex };
    }

    if (typeof value === 'object' && value.constructor === Object) {
        const rawEntries = Object.entries(value);
        // a method-bearing object is shaped like a Value or Option impostor, never a data record
        if (rawEntries.length > 0 && rawEntries.every(([, v]) => typeof v !== 'function')) {
            const entries = rawEntries.map(([key, v]) => [key, encodeValue(v, `${name}.${key}`)] as const);
            const fields: {[key: string]: WireCellValue} = {};
            for (const [key, pair] of entries) {
                fields[key] = pair.value;
            }
            return {
                type: {Record: entries.map(([key, pair]) => ({name: key, type: pair.type}))},
                value: fields,
            };
        }
    }

    throw new Error(`Cannot encode value of type ${typeof value}: ${value}`);
}

/** A parameter as it goes on the wire: the same value, with the type in the wire's own rendering. */
export interface WireValue {
    type: WireType;
    value: WireCellValue;
}

function toWire(pair: TypeValuePair): WireValue {
    return {type: typeToWire(pair.type), value: pair.value};
}

export function encodeParams(params: any): WireValue[] | Record<string, WireValue> {
    if (params === undefined || params === null) {
        return [];
    }

    if (Array.isArray(params)) {
        return params.map((param, i) => toWire(encodeValue(param, `$${i + 1}`)));
    } else if (typeof params === 'object') {
        const encoded: Record<string, WireValue> = {};
        for (const [key, value] of Object.entries(params)) {
            encoded[key] = toWire(encodeValue(value, `$${key}`));
        }
        return encoded;
    }

    throw new Error(`Invalid parameters type: expected array or object, got ${typeof params}`);
}
