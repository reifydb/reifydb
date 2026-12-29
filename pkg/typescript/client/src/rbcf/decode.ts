// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { FixedPointKind, FixedPointType, OptionType, Type } from "@reifydb/core";
import { FIXED_POINT_NARROW_PRECISION, NONE_VALUE, describeType, fixedPointType } from "@reifydb/core";

import {
    COL_FLAG_HAS_NONES, COLUMN_DESCRIPTOR_SIZE, ColumnEncoding, RESULT_SET_HEADER_SIZE,
    MESSAGE_HEADER_SIZE,
    RBCF_MAGIC, RBCF_VERSION, TAG_FREE_BIT, TAG_KIND_MASK, TAG_OPTIONAL_BIT, TYPE_CODE, dictIndexWidthFromFlags, typeNameFromCode,
} from "./format";
import { BinaryReader } from "./reader";
import { decodeBitvec } from "./nones";
import { decodeTypeChildren } from "./typeinfo";
import { digitCount, formatFixedPoint } from "./values";
import type { WireColumn, WireResultSet } from "./types";
import { decodeAny, decodeDigestPlain, decodePlain, decodePlainFixedPoint } from "./encoding/plain";
import { decodeDict } from "./encoding/dict";
import { decodeRle, decodeRleFixedPoint } from "./encoding/rle";
import { decodeDelta, decodeDeltaFixedPoint, decodeDeltaRle } from "./encoding/delta";

export function decode(bytes: Uint8Array): WireResultSet[] {
    const r = new BinaryReader(bytes);

    const magic = r.u32();
    if (magic !== RBCF_MAGIC) {
        throw new Error(`RBCF: invalid magic 0x${magic.toString(16)} (expected 0x${RBCF_MAGIC.toString(16)})`);
    }
    const version = r.u16();
    if (version !== RBCF_VERSION) {
        throw new Error(`RBCF: unsupported version ${version} (expected ${RBCF_VERSION})`);
    }
    r.u16();
    const resultCount = r.u32();
    r.u32();

    const results: WireResultSet[] = [];
    for (let i = 0; i < resultCount; i++) results.push(decodeResult(r));
    return results;
}

function decodeResult(r: BinaryReader): WireResultSet {
    const resultStart = r.pos;
    if (r.remaining() < RESULT_SET_HEADER_SIZE) throw new Error("RBCF: result set header truncated");

    r.u32();
    const colCount = r.u16();
    const metaFlags = r.u8();
    const op = r.u8();
    r.u32();
    void resultStart;

    if (metaFlags !== 0) {
        throw new Error(`RBCF: result set meta byte must be 0, found 0x${metaFlags.toString(16).toUpperCase().padStart(2, "0")}`);
    }

    const result: WireResultSet = { columns: [] };
    if (op === 1 || op === 2 || op === 3 || op === 4 || op === 5) result.op = op;
    else if (op !== 0) throw new Error(`RBCF: unknown result set op ${op}`);

    for (let c = 0; c < colCount; c++) result.columns.push(decodeColumn(r));
    return result;
}

function decodeColumn(r: BinaryReader): WireColumn {
    if (r.remaining() < COLUMN_DESCRIPTOR_SIZE) throw new Error("RBCF: column descriptor truncated");

    const typeCode = r.u8();
    const encodingByte = r.u8();
    const flags = r.u8();
    r.u8();
    const nameLen = r.u16();
    r.u16();
    const rowCount = r.u32();
    const nonesLen = r.u32();
    const dataLen = r.u32();
    const offsetsLen = r.u32();
    const extraLen = r.u32();

    const encoding = encodingByte as ColumnEncoding;
    const hasNones = (flags & COL_FLAG_HAS_NONES) !== 0;

    const name = r.utf8(nameLen);
    const namePad = (4 - (nameLen % 4)) % 4;
    if (namePad > 0) r.skip(namePad);

    const nonesBytes = r.bytes(nonesLen);
    const dataBytes = r.bytes(dataLen);
    const offsetsBytes = r.bytes(offsetsLen);
    const extraBytes = r.bytes(extraLen);

    const typeHex = typeCode.toString(16).toUpperCase().padStart(2, "0");
    if ((typeCode & TAG_FREE_BIT) !== 0) {
        throw new Error(`RBCF: column '${name}' has unknown type code 0x${typeHex}`);
    }
    if ((typeCode & TAG_OPTIONAL_BIT) !== 0) {
        throw new Error(
            `RBCF: column '${name}' type code 0x${typeHex} sets the optional bit, ` +
            `but a column is optional only through the has-nones flag`
        );
    }
    const maskLen = hasNones ? (rowCount + 7) >> 3 : 0;
    if (nonesLen !== maskLen) {
        throw new Error(
            `RBCF: column '${name}' nones length ${nonesLen} disagrees with the has-nones flag ` +
            `and row count ${rowCount} (expected ${maskLen})`
        );
    }

    const kind = typeCode & TAG_KIND_MASK;
    const baseName = typeNameFromCode(kind);
    let type: Exclude<Type, OptionType> = baseName as Exclude<Type, OptionType>;
    let payload: string[];

    try {
        if (kind === TYPE_CODE.Enum) {
            const named = decodeEnumName(extraBytes);
            type = { Enum: named.name };
            payload = decodeByStrategy('Utf8', encoding, flags, rowCount, dataBytes, offsetsBytes, named.rest);
        } else if (kind === TYPE_CODE.Digest) {
            if (encoding !== ColumnEncoding.Plain) {
                throw new Error(`digest column must use plain encoding, found ${ColumnEncoding[encoding] ?? encoding}`);
            }
            const digest = decodeDigestPlain(rowCount, dataBytes, offsetsBytes, extraBytes);
            refuseBareNones(baseName, hasNones, digest.payload.filter((cell) => cell === "").length);
            type = digest.type;
            payload = digest.payload;
        } else if (kind === TYPE_CODE.DictionaryId) {
            if (encoding !== ColumnEncoding.Plain && encoding !== ColumnEncoding.BitPack) {
                throw new Error(`${ColumnEncoding[encoding] ?? encoding} encoding not supported for dictionary ids`);
            }
            type = decodeTypeChildren(kind, extraBytes, 0).type;
            payload = decodePlain(baseName, rowCount, dataBytes, offsetsBytes);
        } else if (kind === TYPE_CODE.List || kind === TYPE_CODE.Record || kind === TYPE_CODE.Tuple) {
            const declared = decodeTypeChildren(kind, extraBytes, 0);
            type = declared.type;
            payload = decodeAnyCells(
                describeType(type), hasNones, encoding, flags, rowCount, dataBytes, offsetsBytes,
                extraBytes.subarray(declared.nextPos)
            );
        } else if (kind === TYPE_CODE.Any) {
            payload = decodeAnyCells(baseName, hasNones, encoding, flags, rowCount, dataBytes, offsetsBytes, extraBytes);
        } else if (kind === TYPE_CODE.Decimal) {
            const fixed = decodeFixedPointColumn(baseName as FixedPointKind, encoding, rowCount, dataBytes, extraBytes);
            type = fixed.type;
            payload = fixed.payload;
        } else {
            payload = decodeByStrategy(baseName, encoding, flags, rowCount, dataBytes, offsetsBytes, extraBytes);
        }
    } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        throw new Error(`RBCF: column '${name}' decode failed: ${msg}`);
    }

    if (hasNones) {
        const defined = decodeBitvec(nonesBytes, rowCount);
        for (let i = 0; i < rowCount; i++) {
            if (!defined[i]) payload[i] = NONE_VALUE;
        }
    }

    return { name, type: hasNones ? { Option: type } : type, payload };
}

function decodeAnyCells(
    typeName: string,
    hasNones: boolean,
    encoding: ColumnEncoding,
    flags: number,
    rowCount: number,
    data: Uint8Array,
    offsets: Uint8Array,
    extra: Uint8Array
): string[] {
    if (encoding !== ColumnEncoding.Plain && encoding !== ColumnEncoding.BitPack) {
        return decodeByStrategy("Any", encoding, flags, rowCount, data, offsets, extra);
    }
    const any = decodeAny(rowCount, data);
    refuseBareNones(typeName, hasNones, any.nones);
    return any.payload;
}

function refuseBareNones(typeName: string, hasNones: boolean, nones: number): void {
    if (!hasNones && nones > 0) {
        throw new Error(`column of type ${typeName} holds ${nones} none cells but has no option layer`);
    }
}

function decodeEnumName(extra: Uint8Array): { name: string; rest: Uint8Array } {
    if (extra.length < 2) {
        throw new Error(`enum column name is truncated`);
    }
    const len = new DataView(extra.buffer, extra.byteOffset, extra.byteLength).getUint16(0, true);
    if (extra.length < 2 + len) {
        throw new Error(`enum column name is truncated`);
    }
    return { name: new TextDecoder().decode(extra.subarray(2, 2 + len)), rest: extra.subarray(2 + len) };
}

function decodeFixedPointColumn(
    kind: FixedPointKind,
    encoding: ColumnEncoding,
    rowCount: number,
    data: Uint8Array,
    extra: Uint8Array
): { type: FixedPointType; payload: string[] } {
    if (extra.length !== 2) {
        throw new Error(`${kind} column needs precision and scale in 2 extra bytes, found ${extra.length}`);
    }
    const [precision, scale] = extra;
    const type = fixedPointType(kind, precision, scale);
    const width = precision <= FIXED_POINT_NARROW_PRECISION ? 16 : 32;
    let values: bigint[];
    switch (encoding) {
        case ColumnEncoding.Plain:
            values = decodePlainFixedPoint(rowCount, data, width);
            break;
        case ColumnEncoding.Rle:
            values = decodeRleFixedPoint(rowCount, data, width);
            break;
        case ColumnEncoding.Delta:
            values = decodeDeltaFixedPoint(rowCount, data, width, false);
            break;
        case ColumnEncoding.DeltaRle:
            values = decodeDeltaFixedPoint(rowCount, data, width, true);
            break;
        default:
            throw new Error(`${ColumnEncoding[encoding] ?? encoding} encoding not supported for type ${kind}`);
    }
    for (const value of values) {
        if (digitCount(value) > precision) {
            throw new Error(`${kind} value ${value} has more digits than precision ${precision}`);
        }
    }
    return { type, payload: values.map((value) => formatFixedPoint(value, scale)) };
}

function decodeByStrategy(
    typeName: ReturnType<typeof typeNameFromCode>,
    encoding: ColumnEncoding,
    flags: number,
    rowCount: number,
    data: Uint8Array,
    offsets: Uint8Array,
    extra: Uint8Array
): string[] {
    switch (encoding) {
        case ColumnEncoding.Plain:
        case ColumnEncoding.BitPack:
            return decodePlain(typeName, rowCount, data, offsets);
        case ColumnEncoding.Dict:
            return decodeDict(typeName, rowCount, data, extra, dictIndexWidthFromFlags(flags));
        case ColumnEncoding.Rle:
            return decodeRle(typeName, rowCount, data);
        case ColumnEncoding.Delta:
            return decodeDelta(typeName, rowCount, data);
        case ColumnEncoding.DeltaRle:
            return decodeDeltaRle(typeName, rowCount, data);
        default:
            throw new Error(`RBCF: unknown encoding ${encoding}`);
    }
}
