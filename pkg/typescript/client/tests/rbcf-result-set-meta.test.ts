// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { describe, expect, it } from "vitest";
import { rbcf, type WireResultSet } from "../src/rbcf";
import { MESSAGE_HEADER_SIZE } from "../src/rbcf/format";

const META_BYTE_AT = MESSAGE_HEADER_SIZE + 6;

function rownumResult(): WireResultSet {
    return {
        columns: [
            { name: "#rownum", type: "Uint64", payload: ["1", "2"] },
            { name: "id", type: "Int32", payload: ["10", "20"] },
        ],
    };
}

describe("rbcf result set meta byte", () => {
    it("writes a zero meta byte for a result set that carries a #rownum column", () => {
        // system columns ride as ordinary columns, so encode must never flag a side section
        expect(rbcf.encode([rownumResult()])[META_BYTE_AT]).toBe(0);
    });

    it("round trips #rownum as an ordinary column", () => {
        // without a side section the #rownum column must survive decode exactly as sent
        expect(rbcf.decode(rbcf.encode([rownumResult()]))).toEqual([rownumResult()]);
    });

    it("rejects a non-zero meta byte", () => {
        // a flagged side section must fail loud, never be read as the first column
        const bytes = rbcf.encode([rownumResult()]);
        bytes[META_BYTE_AT] = 1;
        expect(() => rbcf.decode(bytes)).toThrow("RBCF: result set meta byte must be 0, found 0x01");
    });
});
