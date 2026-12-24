// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { StreamingTable } from "./streaming-table.js";

interface Row {
  id: number;
}

const columns = [{ header: "Id", cell: (r: Row) => String(r.id) }];

function table(data: Row[]) {
  return <StreamingTable data={data} columns={columns} rowKey={(r: Row) => r.id} />;
}

describe("StreamingTable", () => {
  it("does not animate a new top row on a live insert", () => {
    // On a busy feed a new top row lands every push, so any entry animation runs every frame and starves scrolling.
    const { container, rerender } = render(table([{ id: 1 }]));
    rerender(table([{ id: 2 }, { id: 1 }]));
    rerender(table([{ id: 3 }, { id: 2 }, { id: 1 }]));
    expect(container.querySelectorAll(".cascade-flash")).toHaveLength(0);
    expect(container.textContent).toContain("3");
  });
});
