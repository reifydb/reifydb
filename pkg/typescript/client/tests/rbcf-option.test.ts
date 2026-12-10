// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from "vitest";
import { NONE_VALUE } from "@reifydb/core";
import { rbcf, type WireFrame } from "../src/rbcf";
import {
    COL_FLAG_HAS_NONES, ColumnEncoding, FRAME_HEADER_SIZE, MESSAGE_HEADER_SIZE,
    RBCF_MAGIC, RBCF_VERSION, TYPE_CODE, type TypeName,
} from "../src/rbcf/format";
import { encodeBitvec } from "../src/rbcf/nones";
import { BinaryWriter } from "../src/rbcf/writer";

const DEPTH_MARKER = `${NONE_VALUE.slice(0, -1)}:1${NONE_VALUE.slice(-1)}`;

interface ColumnSpec {
    name: string;
    base: TypeName;
    optional: boolean;
    rows: number;
    nones: Uint8Array;
    data: Uint8Array;
    offsets: Uint8Array;
    typeByte?: number;
}

function int32Data(values: number[]): Uint8Array {
    const w = new BinaryWriter();
    for (const v of values) w.i32(v);
    return w.finish().slice();
}

function utf8Data(values: string[]): { data: Uint8Array; offsets: Uint8Array } {
    const data = new BinaryWriter();
    const offsets = new BinaryWriter();
    let end = 0;
    offsets.u32(0);
    for (const v of values) {
        end += data.utf8(v);
        offsets.u32(end);
    }
    return { data: data.finish().slice(), offsets: offsets.finish().slice() };
}

function message(col: ColumnSpec): Uint8Array {
    const w = new BinaryWriter();
    const messageAt = w.reserve(MESSAGE_HEADER_SIZE);
    const frameAt = w.reserve(FRAME_HEADER_SIZE);

    const nameBytes = new TextEncoder().encode(col.name);
    w.u8(col.typeByte ?? TYPE_CODE[col.base]);
    w.u8(ColumnEncoding.Plain);
    w.u8(col.optional ? COL_FLAG_HAS_NONES : 0);
    w.u8(0);
    w.u16(nameBytes.length);
    w.u16(0);
    w.u32(col.rows);
    w.u32(col.nones.length);
    w.u32(col.data.length);
    w.u32(col.offsets.length);
    w.u32(0);
    w.bytes(nameBytes);
    w.zeroes((4 - (nameBytes.length % 4)) % 4);
    w.bytes(col.nones);
    w.bytes(col.data);
    w.bytes(col.offsets);

    w.patchU32(frameAt, col.rows);
    w.patchU16(frameAt + 4, 1);
    w.patchU8(frameAt + 6, 0);
    w.patchU8(frameAt + 7, 0);
    w.patchU32(frameAt + 8, w.length - frameAt);

    w.patchU32(messageAt, RBCF_MAGIC);
    w.patchU16(messageAt + 4, RBCF_VERSION);
    w.patchU16(messageAt + 6, 0);
    w.patchU32(messageAt + 8, 1);
    w.patchU32(messageAt + 12, w.length);
    return w.finish().slice();
}

function decodeOne(col: ColumnSpec) {
    const frames = rbcf.decode(message(col));
    expect(frames).toHaveLength(1);
    expect(frames[0].columns).toHaveLength(1);
    return frames[0].columns[0];
}

describe("RBCF option columns", () => {
    it("bare column decodes as a plain column", () => {
        const col = decodeOne({
            name: "n", base: "Int32", optional: false, rows: 2,
            nones: new Uint8Array(0), data: int32Data([1, 2]), offsets: new Uint8Array(0),
        });
        expect(col).toEqual({ name: "n", type: "Int32", payload: ["1", "2"] });
    });

    it("optional fixed-width: None and Some(v)", () => {
        const col = decodeOne({
            name: "n", base: "Int32", optional: true, rows: 2,
            nones: encodeBitvec([false, true]), data: int32Data([0, 7]), offsets: new Uint8Array(0),
        });
        expect(col).toEqual({ name: "n", type: { Option: "Int32" }, payload: [NONE_VALUE, "7"] });
    });

    it("optional varlen: None and Some(v)", () => {
        const { data, offsets } = utf8Data(["", "ab"]);
        const col = decodeOne({
            name: "s", base: "Utf8", optional: true, rows: 2,
            nones: encodeBitvec([false, true]), data, offsets,
        });
        expect(col).toEqual({ name: "s", type: { Option: "Utf8" }, payload: [NONE_VALUE, "ab"] });
    });

    it("fully populated option column keeps its option type", () => {
        const col = decodeOne({
            name: "n", base: "Int32", optional: true, rows: 2,
            nones: encodeBitvec([true, true]), data: int32Data([1, 2]), offsets: new Uint8Array(0),
        });
        expect(col).toEqual({ name: "n", type: { Option: "Int32" }, payload: ["1", "2"] });
    });

    it("rejects a nones length that disagrees with the mask size for the row count", () => {
        // An optional column carries exactly ceil(rows / 8) mask bytes; a second layer must not be read as data.
        const bytes = message({
            name: "broken", base: "Int32", optional: true, rows: 3,
            nones: new Uint8Array([0x07, 0x07]), data: int32Data([1, 2, 3]), offsets: new Uint8Array(0),
        });
        expect(() => rbcf.decode(bytes)).toThrow(/column 'broken'.*nones length 2.*row count 3 \(expected 1\)/);
    });

    it("rejects a has-nones flag without a mask", () => {
        const bytes = message({
            name: "flagged", base: "Int32", optional: true, rows: 1,
            nones: new Uint8Array(0), data: int32Data([1]), offsets: new Uint8Array(0),
        });
        expect(() => rbcf.decode(bytes)).toThrow(/column 'flagged'.*has-nones flag/);
    });

    it("rejects the optional bit in a column type byte", () => {
        // Optional lives only in the has-nones flag; a type byte with bit 6 must never decode as a column kind.
        const bytes = message({
            name: "tagged", base: "Int32", optional: true, rows: 2, typeByte: (1 << 6) | TYPE_CODE.Int32,
            nones: encodeBitvec([false, true]), data: int32Data([0, 7]), offsets: new Uint8Array(0),
        });
        expect(() => rbcf.decode(bytes)).toThrow(/column 'tagged' type code 0x46 sets the optional bit/);
    });

    it("rejects a none cell in a bare Any column", () => {
        // Without a mask a bare column cannot hold none; an Any none cell there means the encoder lost the optional flag.
        const bytes = message({
            name: "a", base: "Any", optional: false, rows: 2,
            nones: new Uint8Array(0), data: new Uint8Array([TYPE_CODE.Int32, 5, 0, 0, 0, TYPE_CODE.None, TYPE_CODE.Int32]),
            offsets: new Uint8Array(0),
        });
        expect(() => rbcf.decode(bytes)).toThrow("column of type Any holds 1 none cells but has no option layer");
    });
});

describe("RBCF option columns round trip", () => {
    function roundTrip(frame: WireFrame): WireFrame {
        const frames = rbcf.decode(rbcf.encode([frame]));
        expect(frames).toHaveLength(1);
        return frames[0];
    }

    it("bare column is unchanged", () => {
        const frame: WireFrame = {
            columns: [
                { name: "n", type: "Int32", payload: ["1", "2", "3"] },
                { name: "s", type: "Utf8", payload: ["", "ab", "c"] },
            ],
        };
        expect(roundTrip(frame)).toEqual(frame);
    });

    it("optional: None and Some(v) for fixed-width and varlen", () => {
        const frame: WireFrame = {
            columns: [
                { name: "n", type: { Option: "Int32" }, payload: [NONE_VALUE, "7", NONE_VALUE] },
                { name: "s", type: { Option: "Utf8" }, payload: ["ab", NONE_VALUE, "c"] },
            ],
        };
        expect(roundTrip(frame)).toEqual(frame);
    });

    it("fully populated option column keeps its option type", () => {
        const frame: WireFrame = { columns: [{ name: "n", type: { Option: "Int32" }, payload: ["1", "2"] }] };
        expect(roundTrip(frame)).toEqual(frame);
    });

    it("rejects the old depth marker in an optional Int32 column as a parse error", () => {
        // The depth marker is no longer a none; silently reading it as none would hide a stale client.
        const frame: WireFrame = { columns: [{ name: "n", type: { Option: "Int32" }, payload: [DEPTH_MARKER] }] };
        expect(() => rbcf.encode([frame])).toThrow(`RBCF encode: invalid integer '${DEPTH_MARKER}'`);
    });

    it("rejects a none in a bare column", () => {
        // A bare column has no mask, so a none there would reach the server as a placeholder value.
        const frame: WireFrame = { columns: [{ name: "n", type: "Int32", payload: ["1", NONE_VALUE] }] };
        expect(() => rbcf.encode([frame])).toThrow("RBCF encode: column 'n' is not optional and cannot hold none");
    });
});
