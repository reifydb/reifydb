// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from "vitest";
import { NONE_VALUE } from "@reifydb/core";
import { rbcf } from "../src/rbcf";
import { ColumnEncoding, TYPE_CODE } from "../src/rbcf/format";
import { decodeTypeInfo } from "../src/rbcf/typeinfo";
import { decodeAnyValue } from "../src/rbcf/encoding/plain";

const OPTIONAL = 1 << 6;

function le(value: bigint, width: number): number[] {
    const out: number[] = [];
    let v = BigInt.asUintN(width * 8, value);
    for (let i = 0; i < width; i++) {
        out.push(Number(v & 0xffn));
        v >>= 8n;
    }
    return out;
}

function u16(v: number): number[] {
    return le(BigInt(v), 2);
}

function u32(v: number): number[] {
    return le(BigInt(v), 4);
}

function utf8(text: string): number[] {
    return [...new TextEncoder().encode(text)];
}

interface ColumnSpec {
    kind: number;
    encoding: ColumnEncoding;
    rowCount: number;
    data: number[];
    extra: number[];
    nones?: number[];
}

function message(spec: ColumnSpec): Uint8Array {
    const flags = spec.nones ? 1 : 0;
    const nones = spec.nones ?? [];
    const column = [
        spec.kind, spec.encoding, flags, 0,
        1, 0, 0, 0,
        ...u32(spec.rowCount), ...u32(nones.length), ...u32(spec.data.length), ...u32(0), ...u32(spec.extra.length),
        0x76, 0, 0, 0,
        ...nones, ...spec.data, ...spec.extra,
    ];
    const result = [...u32(spec.rowCount), 1, 0, 0, 0, ...u32(12 + column.length), ...column];
    const bytes = [0x52, 0x42, 0x43, 0x46, 1, 0, 0, 0, ...u32(1), ...u32(16 + result.length), ...result];
    return new Uint8Array(bytes);
}

function decodeColumn(spec: ColumnSpec) {
    return rbcf.decode(message(spec))[0].columns[0];
}

const int32Cell = (v: number) => [TYPE_CODE.Int32, ...le(BigInt(v), 4)];

describe("RBCF DictionaryId columns", () => {
    it("reads the decoded value type from the extra bytes and the ids from the data", () => {
        // A dictionary column must name the type its ids decode to, never a bare DictionaryId.
        const col = decodeColumn({
            kind: TYPE_CODE.DictionaryId,
            encoding: ColumnEncoding.Plain,
            rowCount: 2,
            data: [2, ...u16(300), ...u16(5)],
            extra: [TYPE_CODE.Utf8],
        });
        expect(col).toEqual({ name: "v", type: { DictionaryId: "Utf8" }, payload: ["300", "5"] });
    });

    it("keeps an optional decoded type inside the DictionaryId and the column option outside", () => {
        // The child option bit and the column has-nones flag are separate layers and must not merge.
        const col = decodeColumn({
            kind: TYPE_CODE.DictionaryId,
            encoding: ColumnEncoding.Plain,
            rowCount: 2,
            data: [1, 7, 0],
            extra: [OPTIONAL | TYPE_CODE.Int64],
            nones: [0b01],
        });
        expect(col).toEqual({ name: "v", type: { Option: { DictionaryId: { Option: "Int64" } } }, payload: ["7", NONE_VALUE] });
    });

    it("reads a nested decoded type", () => {
        // The child is a full type, so a Decimal child must consume its precision and scale bytes.
        const col = decodeColumn({
            kind: TYPE_CODE.DictionaryId,
            encoding: ColumnEncoding.Plain,
            rowCount: 1,
            data: [4, ...u32(70000)],
            extra: [TYPE_CODE.Decimal, 12, 2],
        });
        expect(col.type).toEqual({ DictionaryId: { Decimal: { precision: 12, scale: 2 } } });
        expect(col.payload).toEqual(["70000"]);
    });

    it("rejects an encoding other than plain", () => {
        // The Rust decoder refuses every other encoding for dictionary ids, so the client must too.
        expect(() =>
            decodeColumn({ kind: TYPE_CODE.DictionaryId, encoding: ColumnEncoding.Rle, rowCount: 0, data: [], extra: [TYPE_CODE.Utf8] })
        ).toThrow("Rle encoding not supported for dictionary ids");
    });

    it("rejects a column with no child type", () => {
        // A dictionary column without its child type is the old layout and must fail loud.
        expect(() =>
            decodeColumn({ kind: TYPE_CODE.DictionaryId, encoding: ColumnEncoding.Plain, rowCount: 1, data: [1, 7], extra: [] })
        ).toThrow("typeinfo truncated");
    });
});

describe("RBCF List, Record and Tuple columns", () => {
    it("reads a List column type from the extra bytes and each cell as a typed List value", () => {
        // The cell repeats its element type before the count, so skipping it would misread every item.
        const cell = [TYPE_CODE.List, TYPE_CODE.Int32, ...u32(2), ...int32Cell(1), ...int32Cell(2)];
        const col = decodeColumn({ kind: TYPE_CODE.List, encoding: ColumnEncoding.Plain, rowCount: 1, data: cell, extra: [TYPE_CODE.Int32] });
        expect(col).toEqual({ name: "v", type: { List: "Int32" }, payload: ["[1, 2]"] });
    });

    it("reads a Record column type with its field names and types", () => {
        // The field list is the record shape; losing it would leave the column untyped.
        const fields = [...u16(1), ...u16(1), ...utf8("k"), TYPE_CODE.Bool];
        const cell = [TYPE_CODE.Record, ...fields, ...u32(1), ...u32(1), ...utf8("k"), TYPE_CODE.Bool, 0];
        const col = decodeColumn({ kind: TYPE_CODE.Record, encoding: ColumnEncoding.Plain, rowCount: 1, data: cell, extra: fields });
        expect(col).toEqual({ name: "v", type: { Record: [{ name: "k", type: "Bool" }] }, payload: ["{k: false}"] });
    });

    it("reads a Tuple column type with its element types in order", () => {
        // Element order is the tuple shape; a swapped order would retype every position.
        const elements = [...u16(2), TYPE_CODE.Int8, TYPE_CODE.Uint8];
        const cell = [TYPE_CODE.Tuple, ...elements, ...u32(2), TYPE_CODE.Int8, 1, TYPE_CODE.Uint8, 2];
        const col = decodeColumn({ kind: TYPE_CODE.Tuple, encoding: ColumnEncoding.Plain, rowCount: 1, data: cell, extra: elements });
        expect(col).toEqual({ name: "v", type: { Tuple: ["Int8", "Uint8"] }, payload: ["(1, 2)"] });
    });

    it("reads a List of DictionaryId whose items carry their own decoded type", () => {
        // A DictionaryId item writes its decoded type before the width byte, so the width is not the next byte.
        const element = [TYPE_CODE.DictionaryId, TYPE_CODE.Utf8];
        const cell = [TYPE_CODE.List, ...element, ...u32(1), ...element, 2, ...u16(300)];
        const col = decodeColumn({ kind: TYPE_CODE.List, encoding: ColumnEncoding.Plain, rowCount: 1, data: cell, extra: element });
        expect(col).toEqual({ name: "v", type: { List: { DictionaryId: "Utf8" } }, payload: ["[300]"] });
    });

    it("keeps none cells of an optional List column as none", () => {
        // A none cell is a typed none in the data and must surface as none, not as an empty list.
        const cell = [TYPE_CODE.List, TYPE_CODE.Int32, ...u32(1), ...int32Cell(9)];
        const none = [TYPE_CODE.None, TYPE_CODE.List, TYPE_CODE.Int32];
        const col = decodeColumn({
            kind: TYPE_CODE.List,
            encoding: ColumnEncoding.Plain,
            rowCount: 2,
            data: [...cell, ...none],
            extra: [TYPE_CODE.Int32],
            nones: [0b01],
        });
        expect(col).toEqual({ name: "v", type: { Option: { List: "Int32" } }, payload: ["[9]", NONE_VALUE] });
    });
});

describe("RBCF nested kind values and typeinfo", () => {
    it("reads a DictionaryId type value with its decoded type", () => {
        // The typeinfo child must be consumed, or the next type in the stream would start one byte early.
        expect(decodeTypeInfo(new Uint8Array([TYPE_CODE.DictionaryId, OPTIONAL | TYPE_CODE.Utf8]), 0))
            .toEqual({ name: "DictionaryId(Option(Utf8))", nextPos: 2 });
    });

    it("reads a DictionaryId value as its decoded type, a width byte and the id", () => {
        // The decoded type comes before the width, so reading the width first would take the type tag as width.
        const bytes = [TYPE_CODE.DictionaryId, TYPE_CODE.Utf8, 2, ...u16(300)];
        expect(decodeAnyValue(new Uint8Array(bytes), 0)).toEqual({ value: "300", nextPos: bytes.length });
    });

    it("reads a Record value whose field types precede the field values", () => {
        // A record value carries its type entry first; the count is only after it.
        const bytes = [
            TYPE_CODE.Record, ...u16(1), ...u16(1), ...utf8("k"), TYPE_CODE.Int32,
            ...u32(1), ...u32(1), ...utf8("k"), ...int32Cell(4),
        ];
        expect(decodeAnyValue(new Uint8Array(bytes), 0)).toEqual({ value: "{k: 4}", nextPos: bytes.length });
    });
});
