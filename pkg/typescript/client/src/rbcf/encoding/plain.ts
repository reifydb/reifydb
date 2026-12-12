// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { DigestValue, FIXED_POINT_MAX_PRECISION, NONE_VALUE, digestTypeName, type DigestType } from "@reifydb/core";

import { TYPE_CODE, type TypeName } from "../format";
import {
    readF32, readF64, readI8, readI16, readI32, readI64, readI128, readI256,
    readU16, readU32, readU64, readU128,
} from "../reader";
import { DIGEST_PARAMS_SIZE, decodeDigestParams, decodeTypeChildren, decodeTypeInfo } from "../typeinfo";
import {
    formatBlob, formatDate, formatDateTime, formatDuration, formatF32, formatF64,
    digitCount, formatFixedPoint, formatTime, formatUuid,
} from "../values";
import { decodeBitvec } from "../nones";

export function decodePlain(
    typeName: TypeName,
    rowCount: number,
    data: Uint8Array,
    offsets: Uint8Array
): string[] {
    const out = new Array<string>(rowCount);
    switch (typeName) {
        case "Bool": {
            const bits = decodeBitvec(data, rowCount);
            for (let i = 0; i < rowCount; i++) out[i] = bits[i] ? "true" : "false";
            return out;
        }
        case "Int8":
            for (let i = 0; i < rowCount; i++) out[i] = readI8(data, i).toString();
            return out;
        case "Int16":
            for (let i = 0; i < rowCount; i++) out[i] = readI16(data, i * 2).toString();
            return out;
        case "Int32":
            for (let i = 0; i < rowCount; i++) out[i] = readI32(data, i * 4).toString();
            return out;
        case "Int64":
            for (let i = 0; i < rowCount; i++) out[i] = readI64(data, i * 8).toString();
            return out;
        case "Int128":
            for (let i = 0; i < rowCount; i++) out[i] = readI128(data, i * 16).toString();
            return out;
        case "Uint8":
            for (let i = 0; i < rowCount; i++) out[i] = data[i].toString();
            return out;
        case "Uint16":
            for (let i = 0; i < rowCount; i++) out[i] = readU16(data, i * 2).toString();
            return out;
        case "Uint32":
            for (let i = 0; i < rowCount; i++) out[i] = readU32(data, i * 4).toString();
            return out;
        case "Uint64":
            for (let i = 0; i < rowCount; i++) out[i] = readU64(data, i * 8).toString();
            return out;
        case "Uint128":
            for (let i = 0; i < rowCount; i++) out[i] = readU128(data, i * 16).toString();
            return out;
        case "Float32":
            for (let i = 0; i < rowCount; i++) out[i] = formatF32(readF32(data, i * 4));
            return out;
        case "Float64":
            for (let i = 0; i < rowCount; i++) out[i] = formatF64(readF64(data, i * 8));
            return out;
        case "Date":
            for (let i = 0; i < rowCount; i++) out[i] = formatDate(readI32(data, i * 4));
            return out;
        case "DateTime":
            for (let i = 0; i < rowCount; i++) out[i] = formatDateTime(readI64(data, i * 8));
            return out;
        case "Time":
            for (let i = 0; i < rowCount; i++) out[i] = formatTime(readU64(data, i * 8));
            return out;
        case "Duration":
            for (let i = 0; i < rowCount; i++) {
                const off = i * 16;
                const months = readI32(data, off);
                const days = readI32(data, off + 4);
                const nanos = readI64(data, off + 8);
                out[i] = formatDuration(months, days, nanos);
            }
            return out;
        case "IdentityId":
        case "Uuid4":
        case "Uuid7":
            for (let i = 0; i < rowCount; i++) out[i] = formatUuid(data.subarray(i * 16, i * 16 + 16));
            return out;
        case "Utf8":
            return decodeVarlenStrings(data, offsets, rowCount);
        case "Blob":
            return decodeVarlenBlobs(data, offsets, rowCount);
        case "Any":
            return decodeAny(rowCount, data).payload;
        case "DictionaryId":
            return decodeDictionaryIds(rowCount, data);
    }
    throw new Error(`RBCF: unsupported type in plain decode: ${typeName}`);
}

function decodeU32Offsets(offsets: Uint8Array, rowCount: number): number[] {
    const result = new Array<number>(rowCount + 1);
    for (let i = 0; i <= rowCount; i++) result[i] = readU32(offsets, i * 4);
    return result;
}

function decodeVarlenStrings(data: Uint8Array, offsets: Uint8Array, rowCount: number): string[] {
    const offs = decodeU32Offsets(offsets, rowCount);
    const decoder = new TextDecoder("utf-8");
    const out = new Array<string>(rowCount);
    for (let i = 0; i < rowCount; i++) out[i] = decoder.decode(data.subarray(offs[i], offs[i + 1]));
    return out;
}

function decodeVarlenBlobs(data: Uint8Array, offsets: Uint8Array, rowCount: number): string[] {
    const offs = decodeU32Offsets(offsets, rowCount);
    const out = new Array<string>(rowCount);
    for (let i = 0; i < rowCount; i++) out[i] = formatBlob(data.subarray(offs[i], offs[i + 1]));
    return out;
}

export function decodeDigestPlain(
    rowCount: number,
    data: Uint8Array,
    offsets: Uint8Array,
    extra: Uint8Array
): { type: DigestType; payload: string[] } {
    const type = decodeDigestParams(extra, 0);
    if (extra.length !== DIGEST_PARAMS_SIZE) {
        throw new Error(`digest column extra section has ${extra.length - DIGEST_PARAMS_SIZE} trailing bytes`);
    }
    if (offsets.length !== (rowCount + 1) * 4) {
        throw new Error(`digest column offsets length ${offsets.length} does not match row count ${rowCount}`);
    }
    const offs = decodeU32Offsets(offsets, rowCount);
    const payload = new Array<string>(rowCount);
    for (let i = 0; i < rowCount; i++) {
        const start = offs[i];
        const end = offs[i + 1];
        if (start > end || end > data.length) {
            throw new Error(`digest row ${i} spans ${start}..${end} outside ${data.length} data bytes`);
        }
        const span = data.subarray(start, end);
        if (span.length === 0) {
            payload[i] = "";
            continue;
        }
        const digest = decodeDigest(span, `row ${i}`);
        if (digest.inner !== type.Digest.inner || digest.accuracy !== type.Digest.accuracy) {
            throw new Error(
                `digest in row ${i} is ${digestTypeName(digest.type)} but the column is ${digestTypeName(type)}`
            );
        }
        payload[i] = formatBlob(span);
    }
    return { type, payload };
}

function decodeDigest(bytes: Uint8Array, where: string): DigestValue {
    try {
        return new DigestValue(bytes);
    } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        throw new Error(`invalid digest in ${where}: ${msg}`);
    }
}

export function decodeAny(rowCount: number, data: Uint8Array): { payload: string[]; nones: number } {
    const payload = new Array<string>(rowCount);
    let nones = 0;
    let pos = 0;
    for (let i = 0; i < rowCount; i++) {
        if (data[pos] === TYPE_CODE.None) nones++;
        const { value, nextPos } = decodeAnyValue(data, pos);
        payload[i] = value;
        pos = nextPos;
    }
    return { payload, nones };
}

export function decodeAnyValue(data: Uint8Array, pos: number): { value: string; nextPos: number } {
    const tag = data[pos];
    pos += 1;
    switch (tag) {
        case TYPE_CODE.None: {
            const inner = decodeTypeInfo(data, pos);
            return { value: NONE_VALUE, nextPos: inner.nextPos };
        }
        case TYPE_CODE.Bool:
            return { value: data[pos] !== 0 ? "true" : "false", nextPos: pos + 1 };
        case TYPE_CODE.Float32:
            return { value: formatF32(readF32(data, pos)), nextPos: pos + 4 };
        case TYPE_CODE.Float64:
            return { value: formatF64(readF64(data, pos)), nextPos: pos + 8 };
        case TYPE_CODE.Int8:
            return { value: readI8(data, pos).toString(), nextPos: pos + 1 };
        case TYPE_CODE.Int16:
            return { value: readI16(data, pos).toString(), nextPos: pos + 2 };
        case TYPE_CODE.Int32:
            return { value: readI32(data, pos).toString(), nextPos: pos + 4 };
        case TYPE_CODE.Int64:
            return { value: readI64(data, pos).toString(), nextPos: pos + 8 };
        case TYPE_CODE.Int128:
            return { value: readI128(data, pos).toString(), nextPos: pos + 16 };
        case TYPE_CODE.Uint8:
            return { value: data[pos].toString(), nextPos: pos + 1 };
        case TYPE_CODE.Uint16:
            return { value: readU16(data, pos).toString(), nextPos: pos + 2 };
        case TYPE_CODE.Uint32:
            return { value: readU32(data, pos).toString(), nextPos: pos + 4 };
        case TYPE_CODE.Uint64:
            return { value: readU64(data, pos).toString(), nextPos: pos + 8 };
        case TYPE_CODE.Uint128:
            return { value: readU128(data, pos).toString(), nextPos: pos + 16 };
        case TYPE_CODE.Date:
            return { value: formatDate(readI32(data, pos)), nextPos: pos + 4 };
        case TYPE_CODE.DateTime:
            return { value: formatDateTime(readI64(data, pos)), nextPos: pos + 8 };
        case TYPE_CODE.Time:
            return { value: formatTime(readU64(data, pos)), nextPos: pos + 8 };
        case TYPE_CODE.Duration: {
            const months = readI32(data, pos);
            const days = readI32(data, pos + 4);
            const nanos = readI64(data, pos + 8);
            return { value: formatDuration(months, days, nanos), nextPos: pos + 16 };
        }
        case TYPE_CODE.IdentityId:
        case TYPE_CODE.Uuid4:
        case TYPE_CODE.Uuid7:
            return { value: formatUuid(data.subarray(pos, pos + 16)), nextPos: pos + 16 };
        case TYPE_CODE.Utf8: {
            const len = readU32(data, pos);
            const slice = data.subarray(pos + 4, pos + 4 + len);
            return { value: new TextDecoder("utf-8").decode(slice), nextPos: pos + 4 + len };
        }
        case TYPE_CODE.Blob: {
            const len = readU32(data, pos);
            return { value: formatBlob(data.subarray(pos + 4, pos + 4 + len)), nextPos: pos + 4 + len };
        }
        case TYPE_CODE.Decimal: {
            if (pos + 2 > data.length) throw new Error("RBCF: Decimal value truncated");
            const precision = data[pos];
            const scale = data[pos + 1];
            if (precision < 1 || precision > FIXED_POINT_MAX_PRECISION) {
                throw new Error(`RBCF: invalid Decimal precision ${precision}`);
            }
            if (scale > precision) throw new Error(`RBCF: Decimal scale ${scale} exceeds precision ${precision}`);
            const unscaled = readI256Checked(data, pos + 2);
            if (digitCount(unscaled) > precision) {
                throw new Error(`RBCF: Decimal ${unscaled} at scale ${scale} exceeds precision ${precision}`);
            }
            return { value: formatFixedPoint(unscaled, scale), nextPos: pos + 34 };
        }
        case TYPE_CODE.Any:
            return decodeAnyValue(data, pos);
        case TYPE_CODE.Digest: {
            const len = readU32(data, pos);
            if (pos + 4 + len > data.length) throw new Error("RBCF: digest value truncated");
            const digest = decodeDigest(data.subarray(pos + 4, pos + 4 + len), "Any value");
            return { value: digest.toString(), nextPos: pos + 4 + len };
        }
        case TYPE_CODE.DictionaryId: {
            pos = decodeTypeChildren(tag, data, pos).nextPos;
            const width = data[pos];
            pos += 1;
            let v: bigint | number;
            switch (width) {
                case 1: v = data[pos]; break;
                case 2: v = readU16(data, pos); break;
                case 4: v = readU32(data, pos); break;
                case 8: v = readU64(data, pos); break;
                case 16: v = readU128(data, pos); break;
                default: throw new Error(`RBCF: invalid DictionaryId width ${width}`);
            }
            return { value: v.toString(), nextPos: pos + width };
        }
        case TYPE_CODE.Type: {
            const info = decodeTypeInfo(data, pos);
            return { value: info.name, nextPos: info.nextPos };
        }
        case TYPE_CODE.List:
        case TYPE_CODE.Tuple: {
            pos = decodeTypeChildren(tag, data, pos).nextPos;
            const count = readU32(data, pos);
            pos += 4;
            const items = new Array<string>(count);
            for (let i = 0; i < count; i++) {
                const item = decodeAnyValue(data, pos);
                items[i] = item.value;
                pos = item.nextPos;
            }
            const open = tag === TYPE_CODE.List ? "[" : "(";
            const close = tag === TYPE_CODE.List ? "]" : ")";
            return { value: `${open}${items.join(", ")}${close}`, nextPos: pos };
        }
        case TYPE_CODE.Record: {
            pos = decodeTypeChildren(tag, data, pos).nextPos;
            const count = readU32(data, pos);
            pos += 4;
            const fields = new Array<string>(count);
            for (let i = 0; i < count; i++) {
                const keyLen = readU32(data, pos);
                pos += 4;
                const key = new TextDecoder("utf-8").decode(data.subarray(pos, pos + keyLen));
                pos += keyLen;
                const field = decodeAnyValue(data, pos);
                pos = field.nextPos;
                fields[i] = `${key}: ${field.value}`;
            }
            return { value: `{${fields.join(", ")}}`, nextPos: pos };
        }
        default:
            throw new Error(`RBCF: unsupported Any type tag: ${tag}`);
    }
}

function readI256Checked(data: Uint8Array, pos: number): bigint {
    if (pos + 32 > data.length) throw new Error("RBCF: 32 byte value truncated");
    const value = readI256(data, pos);
    if (digitCount(value) > FIXED_POINT_MAX_PRECISION) {
        throw new Error(`RBCF: value ${value} exceeds ${FIXED_POINT_MAX_PRECISION} digits`);
    }
    return value;
}

export function decodePlainFixedPoint(rowCount: number, data: Uint8Array, width: 16 | 32): bigint[] {
    if (data.length < rowCount * width) {
        throw new Error(`RBCF: ${data.length} data bytes do not hold ${rowCount} values of ${width} bytes`);
    }
    const out = new Array<bigint>(rowCount);
    for (let i = 0; i < rowCount; i++) out[i] = width === 16 ? readI128(data, i * 16) : readI256(data, i * 32);
    return out;
}

function decodeDictionaryIds(rowCount: number, data: Uint8Array): string[] {
    if (rowCount === 0 || data.length === 0) return [];
    const disc = data[0];
    const out = new Array<string>(rowCount);
    let pos = 1;
    for (let i = 0; i < rowCount; i++) {
        let v: bigint | number;
        switch (disc) {
            case 1:
                v = data[pos];
                pos += 1;
                break;
            case 2:
                v = readU16(data, pos);
                pos += 2;
                break;
            case 4:
                v = readU32(data, pos);
                pos += 4;
                break;
            case 8:
                v = readU64(data, pos);
                pos += 8;
                break;
            case 16:
                v = readU128(data, pos);
                pos += 16;
                break;
            default:
                throw new Error(`RBCF: invalid DictionaryId discriminator ${disc}`);
        }
        out[i] = v.toString();
    }
    return out;
}
