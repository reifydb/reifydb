// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { digestType, digestTypeName, fixedPointType, fixedPointTypeName, type DigestType } from "@reifydb/core";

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

export function decodeTypeInfo(data: Uint8Array, pos: number): DecodedTypeInfo {
    const item = decodeItemTypeInfo(data, pos);
    if ((data[pos] & TAG_OPTIONAL_BIT) !== 0) {
        throw new Error(`RBCF: type ${item.name} is optional where a bare type is expected`);
    }
    return item;
}

function decodeItemTypeInfo(data: Uint8Array, pos: number): DecodedTypeInfo {
    if (pos >= data.length) throw new Error("RBCF: typeinfo truncated");
    const first = data[pos];
    pos += 1;
    const kind = first & TAG_KIND_MASK;
    const optional = (first & TAG_OPTIONAL_BIT) !== 0;
    if (kind === RESERVED_KIND) throw new Error(`RBCF: reserved typeinfo tag 0x${first.toString(16)}`);
    if ((first & TAG_FREE_BIT) !== 0) throw new Error(`RBCF: unknown typeinfo tag 0x${first.toString(16)}`);
    const kindName = typeNameFromCode(kind);

    let base: string;
    switch (kind) {
        case TYPE_CODE.None:
        case TYPE_CODE.Type:
            throw new Error(`RBCF: kind ${kindName} has no standalone value type`);
        case TYPE_CODE.List: {
            const element = decodeItemTypeInfo(data, pos);
            base = `List(${element.name})`;
            pos = element.nextPos;
            break;
        }
        case TYPE_CODE.Record: {
            const count = readU16(data, pos);
            pos += 2;
            const fields: string[] = [];
            for (let i = 0; i < count; i++) {
                const nameLen = readU16(data, pos);
                pos += 2;
                const name = new TextDecoder("utf-8").decode(data.subarray(pos, pos + nameLen));
                pos += nameLen;
                const field = decodeItemTypeInfo(data, pos);
                pos = field.nextPos;
                fields.push(`${name}: ${field.name}`);
            }
            base = `Record(${fields.join(", ")})`;
            break;
        }
        case TYPE_CODE.Tuple: {
            const count = readU16(data, pos);
            pos += 2;
            const elements: string[] = [];
            for (let i = 0; i < count; i++) {
                const element = decodeItemTypeInfo(data, pos);
                pos = element.nextPos;
                elements.push(element.name);
            }
            base = `Tuple(${elements.join(", ")})`;
            break;
        }
        case TYPE_CODE.Digest: {
            base = digestTypeName(decodeDigestParams(data, pos));
            pos += DIGEST_PARAMS_SIZE;
            break;
        }
        case TYPE_CODE.Decimal: {
            if (pos + 2 > data.length) throw new Error("RBCF: Decimal precision and scale truncated");
            base = fixedPointTypeName(fixedPointType("Decimal", data[pos], data[pos + 1]));
            pos += 2;
            break;
        }
        case TYPE_CODE.Enum: {
            const len = readU16(data, pos);
            pos += 2;
            if (pos + len > data.length) throw new Error("RBCF: Enum name truncated");
            base = `Enum(${new TextDecoder("utf-8").decode(data.subarray(pos, pos + len))})`;
            pos += len;
            break;
        }
        default:
            base = kindName;
    }
    return { name: optional ? `Option(${base})` : base, nextPos: pos };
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
