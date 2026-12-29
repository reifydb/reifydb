// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from "vitest";
import { NONE_VALUE, columnsFromWire } from "@reifydb/core";
import { rbcf } from "../src/rbcf";
import {
    COL_FLAG_HAS_NONES, ColumnEncoding, RESULT_SET_HEADER_SIZE, MESSAGE_HEADER_SIZE,
    RBCF_MAGIC, RBCF_VERSION, TAG_OPTIONAL_BIT, TYPE_CODE,
} from "../src/rbcf/format";
import { decodeAny } from "../src/rbcf/encoding/plain";
import { encodeBitvec } from "../src/rbcf/nones";
import { decodeTypeInfo } from "../src/rbcf/typeinfo";
import { BinaryWriter } from "../src/rbcf/writer";

function enumMessage(enumName: string, names: string[], nones?: boolean[]): Uint8Array {
    // Kind 31 is laid out like Utf8 with the qualified enum name in front of the extra section.
    const data = new BinaryWriter();
    const offsets = new BinaryWriter();
    let end = 0;
    offsets.u32(0);
    for (const v of names) {
        end += data.utf8(v);
        offsets.u32(end);
    }
    const dataBytes = data.finish().slice();
    const offsetBytes = offsets.finish().slice();
    const nameBytes = new TextEncoder().encode(enumName);
    const extra = new Uint8Array(2 + nameBytes.length);
    new DataView(extra.buffer).setUint16(0, nameBytes.length, true);
    extra.set(nameBytes, 2);
    const noneBytes = nones ? encodeBitvec(nones) : new Uint8Array(0);

    const w = new BinaryWriter();
    const messageAt = w.reserve(MESSAGE_HEADER_SIZE);
    const resultAt = w.reserve(RESULT_SET_HEADER_SIZE);
    const columnName = new TextEncoder().encode("status");
    w.u8(TYPE_CODE.Enum);
    w.u8(ColumnEncoding.Plain);
    w.u8(nones ? COL_FLAG_HAS_NONES : 0);
    w.u8(0);
    w.u16(columnName.length);
    w.u16(0);
    w.u32(names.length);
    w.u32(noneBytes.length);
    w.u32(dataBytes.length);
    w.u32(offsetBytes.length);
    w.u32(extra.length);
    w.bytes(columnName);
    w.zeroes((4 - (columnName.length % 4)) % 4);
    w.bytes(noneBytes);
    w.bytes(dataBytes);
    w.bytes(offsetBytes);
    w.bytes(extra);

    w.patchU32(resultAt, names.length);
    w.patchU16(resultAt + 4, 1);
    w.patchU8(resultAt + 6, 0);
    w.patchU8(resultAt + 7, 0);
    w.patchU32(resultAt + 8, w.length - resultAt);
    w.patchU32(messageAt, RBCF_MAGIC);
    w.patchU16(messageAt + 4, RBCF_VERSION);
    w.patchU16(messageAt + 6, 0);
    w.patchU32(messageAt + 8, 1);
    w.patchU32(messageAt + 12, w.length);
    return w.finish().slice();
}

describe("RBCF enum columns", () => {
    it("decode kind 31 as an enum column of plain names", () => {
        // The column type names the enum and cells are plain names; a tag here means the old layout.
        const [result] = rbcf.decode(enumMessage("s::status", ["todo", "doing"]));
        expect(result.columns[0]).toEqual({ name: "status", type: { Enum: "s::status" }, payload: ["todo", "doing"] });
    });

    it("keep none rows of an optional enum as none", () => {
        // A none tag must stay none, not become an empty name.
        const [result] = rbcf.decode(enumMessage("s::status", ["", "done"], [false, true]));
        expect(result.columns[0]).toEqual({
            name: "status", type: { Option: { Enum: "s::status" } }, payload: [NONE_VALUE, "done"],
        });
    });

    it("refuse a kind 31 column whose name is cut short", () => {
        // A truncated name must fail loud, otherwise the rest of the extra is read as a wrong name.
        const bytes = enumMessage("s::status", ["todo"]);
        const extraLenAt = MESSAGE_HEADER_SIZE + RESULT_SET_HEADER_SIZE + 24;
        new DataView(bytes.buffer, bytes.byteOffset).setUint32(extraLenAt, 1, true);
        expect(() => rbcf.decode(bytes)).toThrow();
    });

    it("round trip the enum type through the TS encoder", () => {
        // Encode must write what decode reads, otherwise a forwarded result set drops the enum type.
        const column = { name: "status", type: { Enum: "s::status" }, payload: ["todo"] };
        const [result] = rbcf.decode(rbcf.encode([{ columns: [column] }]));
        expect(result.columns[0]).toEqual(column);
    });
});

describe("json enum columns", () => {
    it("read the enum descriptor as an enum type with the qualified name", () => {
        // `{"id":"Enum","enum":"ns::name"}` with names as payload, under Option when nullable.
        const [plain, optional] = columnsFromWire([
            { name: "a", type: { id: "Enum", enum: "s::status" }, payload: ["doing"] },
            { name: "b", type: { id: "Option", underlying: { id: "Enum", enum: "s::status" } }, payload: ["done"] },
        ]);
        expect(plain).toEqual({ name: "a", type: { Enum: "s::status" }, payload: ["doing"] });
        expect(optional).toEqual({ name: "b", type: { Option: { Enum: "s::status" } }, payload: ["done"] });
    });

    it("refuse an enum descriptor with a numeric enum", () => {
        // An id is no longer part of the wire, so the old descriptor must be refused, not half read.
        expect(() => columnsFromWire([{ name: "a", type: { id: "Enum", enum: 7 } as any, payload: ["1"] }])).toThrow();
    });
});

function enumTypeInfo(name: string): number[] {
    const bytes = Array.from(new TextEncoder().encode(name));
    return [TYPE_CODE.Enum, bytes.length & 0xff, bytes.length >> 8, ...bytes];
}

describe("Enum typeinfo inside a value", () => {
    it("reads the enum name and leaves the next cell in place", () => {
        // Without the name being consumed the int32 cell is read from the middle of the enum name.
        const data = new Uint8Array([TYPE_CODE.Type, ...enumTypeInfo("color"), TYPE_CODE.Int32, 7, 0, 0, 0]);
        expect(decodeAny(2, data).payload).toEqual(["Enum(color)", "7"]);
    });

    it("refuses an enum name cut short", () => {
        // A short name must fail loudly instead of decoding past the end of the buffer.
        const data = new Uint8Array(enumTypeInfo("color").slice(0, 5));
        expect(() => decodeTypeInfo(data, 0)).toThrow("RBCF: Enum name truncated");
    });

    it("reads a none of an enum and the cell after it", () => {
        // The none carries the enum as its inner type, so the name must be consumed before the next cell.
        const data = new Uint8Array([TYPE_CODE.None, ...enumTypeInfo("color"), TYPE_CODE.Int32, 7, 0, 0, 0]);
        expect(decodeAny(2, data).payload).toEqual([NONE_VALUE, "7"]);
    });

    it("reads an enum as a list element", () => {
        // The list element typeinfo recurses, so a missing enum case would misplace the next cell.
        const data = new Uint8Array([
            TYPE_CODE.Type, TYPE_CODE.List, ...enumTypeInfo("color"), TYPE_CODE.Int32, 7, 0, 0, 0,
        ]);
        expect(decodeAny(2, data).payload).toEqual(["List(Enum(color))", "7"]);
    });

    it("reads an enum record field and the field after it", () => {
        // The second field name must start right after the enum name bytes.
        const data = new Uint8Array([
            TYPE_CODE.Type, TYPE_CODE.Record, 2, 0,
            1, 0, ..."a".split("").map((c) => c.charCodeAt(0)), ...enumTypeInfo("color"),
            1, 0, ..."b".split("").map((c) => c.charCodeAt(0)), TYPE_CODE.Int32,
        ]);
        expect(decodeAny(1, data).payload).toEqual(["Record(a: Enum(color), b: Int32)"]);
    });

    it("reads two enums in a tuple with names of different lengths", () => {
        // The second enum starts exactly where the first name ends, never at a fixed offset.
        const data = new Uint8Array([TYPE_CODE.Type, TYPE_CODE.Tuple, 2, 0, ...enumTypeInfo("a"), ...enumTypeInfo("bb")]);
        expect(decodeAny(1, data).payload).toEqual(["Tuple(Enum(a), Enum(bb))"]);
    });

    it("reads an optional enum nested in a list", () => {
        // The optional bit must not hide the enum kind, or the name bytes are left unread.
        const optional = enumTypeInfo("color");
        optional[0] |= TAG_OPTIONAL_BIT;
        const data = new Uint8Array([TYPE_CODE.Type, TYPE_CODE.List, ...optional, TYPE_CODE.Int32, 7, 0, 0, 0]);
        expect(decodeAny(2, data).payload).toEqual(["List(Option(Enum(color)))", "7"]);
    });

    it("keeps a qualified enum name whole", () => {
        // The namespace separator is part of the name and must not be split or dropped.
        const data = new Uint8Array([TYPE_CODE.Type, ...enumTypeInfo("shop::color")]);
        expect(decodeAny(1, data).payload).toEqual(["Enum(shop::color)"]);
    });

    it("counts the name length in bytes for a multibyte name", () => {
        // Counting characters instead of bytes would leave the tail of the name to be read as the next cell.
        const data = new Uint8Array([TYPE_CODE.Type, ...enumTypeInfo("c\u00f6l\u{1F642}r"), TYPE_CODE.Int32, 7, 0, 0, 0]);
        expect(decodeAny(2, data).payload).toEqual(["Enum(c\u00f6l\u{1F642}r)", "7"]);
    });

    it("reads an empty enum name as Rust writes it", () => {
        // A zero length name is valid on the wire and must not swallow the next cell.
        const data = new Uint8Array([TYPE_CODE.Type, ...enumTypeInfo(""), TYPE_CODE.Int32, 7, 0, 0, 0]);
        expect(decodeAny(2, data).payload).toEqual(["Enum()", "7"]);
    });

    it("refuses an enum whose length prefix is cut short", () => {
        // A one byte length prefix must fail instead of reading a length from past the buffer end.
        expect(() => decodeTypeInfo(new Uint8Array([TYPE_CODE.Enum, 5]), 0)).toThrow("RBCF: Enum name truncated");
    });

    it("refuses an optional enum where a bare type is expected", () => {
        // A top level typeinfo is never optional, enum or not.
        const optional = enumTypeInfo("color");
        optional[0] |= TAG_OPTIONAL_BIT;
        expect(() => decodeTypeInfo(new Uint8Array(optional), 0)).toThrow("is optional where a bare type is expected");
    });
});
