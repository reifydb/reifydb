// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { type ReactNode } from "react";
import { Table, TableHead, TableHeader, TableBody, TableRow, TableCell } from "./table.js";
import { Skeleton } from "../skeleton/skeleton.js";

export interface StreamingColumn<T> {
  header: ReactNode;
  headerClassName?: string;
  cell: (row: T) => ReactNode;
  cellClassName?: string | ((row: T) => string);

  skeleton?: ReactNode;
}

export interface StreamingTableProps<T> {

  data: T[] | null;

  columns: StreamingColumn<T>[];

  rowKey: (row: T) => string | number;

  heroIndex?: number;

  skeletonCount?: number;

  emptyState?: ReactNode;

  className?: string;

  rowClassName?: string | ((row: T, index: number) => string);
}

export function StreamingTable<T>({
  data,
  columns,
  rowKey,
  heroIndex = 0,
  skeletonCount = 8,
  emptyState,
  className = "",
  rowClassName,
}: StreamingTableProps<T>) {
  const hero = columns[heroIndex] ?? columns[0];
  const rest = columns.filter((_, i) => i !== heroIndex);

  const resolveRowClass = (row: T, i: number) => {
    if (typeof rowClassName === "function") return rowClassName(row, i);
    if (rowClassName) return rowClassName;
    return "";
  };

  const desktopSkeletonRow = (keyId: string) => (
    <TableRow key={keyId} className="[overflow-anchor:none]">
      {columns.map((col, j) => {
        const cc = typeof col.cellClassName === "function" ? "" : (col.cellClassName ?? "");
        const isRight = cc.includes("text-right");
        return (
          <TableCell key={j} className={cc}>
            {col.skeleton ?? <Skeleton className={`h-4 w-16 ${isRight ? "ml-auto" : ""}`} />}
          </TableCell>
        );
      })}
    </TableRow>
  );

  const mobileSkeletonCard = (keyId: string) => (
    <div key={keyId} className="px-4 py-4 font-mono text-xs [overflow-anchor:none]">
      <div className="flex justify-center">
        <Skeleton className="h-4 w-32" />
      </div>
      <div className="mt-3 grid grid-cols-2 gap-2">
        {rest.map((_, j) => (
          <div key={j} className="flex flex-col items-center justify-center gap-1 rounded-md border border-border-default bg-bg-secondary/40 px-3 py-3 text-center">
            <Skeleton className="h-4 w-16" />
            <Skeleton className="h-2 w-10" />
          </div>
        ))}
      </div>
    </div>
  );

  const showEmpty = data !== null && data.length === 0 && emptyState !== undefined;
  const padCount = data === null || showEmpty
    ? 0
    : Math.max(0, skeletonCount - data.length);

  return (
    <>
      <div className="hidden md:block [overflow-anchor:none]">
        <Table className={className}>
          <TableHead>
            {columns.map((col, i) => (
              <TableHeader key={i} className={col.headerClassName}>
                {col.header}
              </TableHeader>
            ))}
          </TableHead>
          <TableBody>
            {!data
              ? Array.from({ length: skeletonCount }, (_, i) => desktopSkeletonRow(`skel-${i}`))
              : showEmpty
                ? emptyState
                : (
                    <>
                      {data.map((row, i) => {
                        const key = rowKey(row);
                        const rc = resolveRowClass(row, i);
                        return (
                          <TableRow key={key} className={`[overflow-anchor:none] ${rc}`.trim()}>
                            {columns.map((col, j) => {
                              const cc = typeof col.cellClassName === "function" ? col.cellClassName(row) : col.cellClassName;
                              return (
                                <TableCell key={j} className={cc}>
                                  {col.cell(row)}
                                </TableCell>
                              );
                            })}
                          </TableRow>
                        );
                      })}
                      {Array.from({ length: padCount }, (_, i) => desktopSkeletonRow(`pad-${i}`))}
                    </>
                  )}
          </TableBody>
        </Table>
      </div>

      <div className="md:hidden divide-y divide-border-default [overflow-anchor:none]">
        {!data
          ? Array.from({ length: skeletonCount }, (_, i) => mobileSkeletonCard(`skel-${i}`))
          : showEmpty
            ? emptyState
            : (
                <>
                  {data.map((row, i) => {
                    const key = rowKey(row);
                    const rc = resolveRowClass(row, i);
                    return (
                      <div
                        key={key}
                        className={`px-4 py-4 font-mono text-xs [overflow-anchor:none] ${rc}`.trim()}
                      >
                        <div className="text-center text-sm text-text-primary">{hero.cell(row)}</div>
                        <div className="mt-3 grid grid-cols-2 gap-2">
                          {rest.map((col, j) => (
                            <div key={j} className="flex flex-col items-center justify-center gap-1 rounded-md border border-border-default bg-bg-secondary/40 px-3 py-3 text-center">
                              <span className="text-sm font-medium text-text-primary">{col.cell(row)}</span>
                              <span className="text-[10px] uppercase tracking-wide text-text-muted">{col.header}</span>
                            </div>
                          ))}
                        </div>
                      </div>
                    );
                  })}
                  {Array.from({ length: padCount }, (_, i) => mobileSkeletonCard(`pad-${i}`))}
                </>
              )}
      </div>
    </>
  );
}
