// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { formatValue } from './value';

function quote(text: string): string {
  return /[",\n\r]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

export function toCsv(data: Record<string, unknown>[]): string {
  const columns = Object.keys(data[0] ?? {});
  const lines = data.map((row) => columns.map((column) => quote(formatValue(row[column]))));
  return [columns.map(quote), ...lines].map((cells) => cells.join(',')).join('\n');
}

export function toJson(data: Record<string, unknown>[]): string {
  const rows = data.map((row) => Object.fromEntries(Object.entries(row).map(([key, value]) => [key, formatValue(value)])));
  return JSON.stringify(rows, null, 2);
}
