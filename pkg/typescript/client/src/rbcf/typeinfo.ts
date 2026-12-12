// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {
    describeType, digestType, fixedPointType, isOptionType,
    type DigestType, type OptionType, type RecordField, type Type,
} from "@reifydb/core";

import {
    RESERVED_KIND, TAG_FREE_BIT, TAG_KIND_MASK, TAG_OPTIONAL_BIT,
    TYPE_CODE, typeNameFromCode,
} from "./format";
import { readU16, readU32 } from "./reader";
import { BinaryWriter } from "./writer";

export const DIGEST_PARAMS_SIZE = 5;

export interface DecodedTypeInfo {
    name: string;
    nextPos: number;
}

export interface DecodedType<T extends Type = Type> {
    type: T;
    nextPos: number;
}

export function decodeTypeInfo(data: Uint8Array, pos: number): DecodedTypeInfo {
    const item = decodeTypeSpec(data, pos);
    if (isOptionType(item.type)) {
        throw new Error(`RBCF: type ${describeType(item.type)} is optional where a bare type is expected`);
    }
    return { name: describeType(item.type), nextPos: item.nextPos };
}

function decodeTypeSpec(data: Uint8Array, pos: number): DecodedType {
    if (pos >= data.length) throw new Error("RBCF: typeinfo truncated");
    const first = data[pos];
    const kind = first & TAG_KIND_MASK;
    if (kind === RESERVED_KIND) throw new Error(`RBCF: reserved typeinfo tag 0x${first.toString(16)}`);
    if ((first & TAG_FREE_BIT) !== 0) throw new Error(`RBCF: unknown typeinfo tag 0x${first.toString(16)}`);
    const base = decodeTypeChildren(kind, data, pos + 1);
    return (first & TAG_OPTIONAL_BIT) !== 0 ? { type: { Option: base.type }, nextPos: base.nextPos } : base;
}

export function decodeTypeChildren(kind: number, data: Uint8Array, pos: number): DecodedType<Exclude<Type, OptionType>> {
    const kindName = typeNameFromCode(kind);
    switch (kind) {
        case TYPE_CODE.None:
        case TYPE_CODE.Type:
            throw new Error(`RBCF: kind ${kindName} has no standalone value type`);
        case TYPE_CODE.List: {
            const element = decodeTypeSpec(data, pos);
            return { type: { List: element.type }, nextPos: element.nextPos };
        }
        case TYPE_CODE.DictionaryId: {
            const decoded = decodeTypeSpec(data, pos);
            return { type: { DictionaryId: decoded.type }, nextPos: decoded.nextPos };
        }
        case TYPE_CODE.Record: {
            const count = readU16(data, pos);
            pos += 2;
            const fields: RecordField[] = [];
            for (let i = 0; i < count; i++) {
                const nameLen = readU16(data, pos);
                pos += 2;
                if (pos + nameLen > data.length) throw new Error("RBCF: Record field name truncated");
                const name = new TextDecoder("utf-8").decode(data.subarray(pos, pos + nameLen));
                pos += nameLen;
                const field = decodeTypeSpec(data, pos);
                pos = field.nextPos;
                fields.push({ name, type: field.type });
            }
            return { type: { Record: fields }, nextPos: pos };
        }
        case TYPE_CODE.Tuple: {
            const count = readU16(data, pos);
            pos += 2;
            const elements: Type[] = [];
            for (let i = 0; i < count; i++) {
                const element = decodeTypeSpec(data, pos);
                pos = element.nextPos;
                elements.push(element.type);
            }
            return { type: { Tuple: elements }, nextPos: pos };
        }
        case TYPE_CODE.Digest:
            return { type: decodeDigestParams(data, pos), nextPos: pos + DIGEST_PARAMS_SIZE };
        case TYPE_CODE.Decimal: {
            if (pos + 2 > data.length) throw new Error("RBCF: Decimal precision and scale truncated");
            return { type: fixedPointType("Decimal", data[pos], data[pos + 1]), nextPos: pos + 2 };
        }
        case TYPE_CODE.Enum: {
            const len = readU16(data, pos);
            pos += 2;
            if (pos + len > data.length) throw new Error("RBCF: Enum name truncated");
            return { type: { Enum: new TextDecoder("utf-8").decode(data.subarray(pos, pos + len)) }, nextPos: pos + len };
        }
        default:
            return { type: kindName as Exclude<Type, OptionType>, nextPos: pos };
    }
}

export function decodeDigestParams(data: Uint8Array, pos: number): DigestType {
    if (pos + DIGEST_PARAMS_SIZE > data.length) throw new Error("RBCF: digest params truncated");
    return digestType(typeNameFromCode(data[pos]), readU32(data, pos + 1));
}

export function encodeDigestParams(type: DigestType): Uint8Array {
    const w = new BinaryWriter(DIGEST_PARAMS_SIZE);
    w.u8(TYPE_CODE[type.Digest.inner]);
    w.u32(type.Digest.accuracy);
    return w.finish().slice();
}
