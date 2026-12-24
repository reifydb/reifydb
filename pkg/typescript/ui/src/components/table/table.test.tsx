// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, it, expect, vi } from "vitest";
import { Table, TableHead, TableHeader, TableBody, TableRow, TableCell } from "./table.js";

describe("Table", () => {
  it("renders a table", () => {
    render(
      <Table>
        <TableHead>
          <TableHeader>Col</TableHeader>
        </TableHead>
        <TableBody>
          <TableRow>
            <TableCell>Data</TableCell>
          </TableRow>
        </TableBody>
      </Table>,
    );
    expect(screen.getByRole("table")).toBeInTheDocument();
    expect(screen.getByText("Col")).toBeInTheDocument();
    expect(screen.getByText("Data")).toBeInTheDocument();
  });

  it("supports clickable headers", async () => {
    const onClick = vi.fn();
    render(
      <Table>
        <TableHead>
          <TableHeader onClick={onClick}>Sort</TableHeader>
        </TableHead>
        <TableBody>
          <TableRow><TableCell>Row</TableCell></TableRow>
        </TableBody>
      </Table>,
    );
    await userEvent.click(screen.getByText("Sort"));
    expect(onClick).toHaveBeenCalledOnce();
  });

  it("supports clickable rows", async () => {
    const onClick = vi.fn();
    render(
      <Table>
        <TableHead>
          <TableHeader>Col</TableHeader>
        </TableHead>
        <TableBody>
          <TableRow onClick={onClick}><TableCell>Click me</TableCell></TableRow>
        </TableBody>
      </Table>,
    );
    await userEvent.click(screen.getByText("Click me"));
    expect(onClick).toHaveBeenCalledOnce();
  });
});

describe("TableRow", () => {
  it("never fades its background", () => {
    // A live insert moves every row; with a transition the rows animate on each push instead of showing the change at once.
    render(
      <table>
        <tbody>
          <TableRow>
            <TableCell>Data</TableCell>
          </TableRow>
        </tbody>
      </table>,
    );
    const classes = screen.getByRole("row").className.split(/\s+/);
    expect(classes.filter((name) => /^(transition|animate)/.test(name))).toEqual([]);
  });
});
