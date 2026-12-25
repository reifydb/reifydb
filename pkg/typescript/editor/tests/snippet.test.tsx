// @vitest-environment jsdom
// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createElement } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, renderHook, screen } from '@testing-library/react';
import { Snippet } from '../src/components/snippet';
import { useTheme } from '@reifydb/ui';
import type { ExecutionResult } from '../src/types';

vi.mock('@monaco-editor/react', () => ({
  default: ({ value, theme }: { value: string; theme: string }) => createElement('pre', { 'data-testid': 'code', 'data-theme': theme }, value),
}));

vi.setConfig({ testTimeout: 3000 });
afterEach(() => {
  cleanup();
  localStorage.clear();
  delete document.documentElement.dataset.theme;
});

function show(result: ExecutionResult, readonly = false) {
  const execute = vi.fn(async () => result);
  const { container } = render(createElement(Snippet, { executor: { execute }, initialCode: 'from t', title: 'Orders', readonly }));
  return { execute, box: container.firstElementChild as HTMLElement };
}

const rows: ExecutionResult = { success: true, data: [{ id: 1 }, { id: 2 }, { id: 3 }], executionTime: 2 };

describe('snippet', () => {
  it.each([['day', 'rql-day'], ['night', 'rql-night']] as const)('by %s the box and the code follow the page', (theme, code) => {
    // A box that is forced dark leaves dark bars around light code.
    document.documentElement.dataset.theme = theme;
    const { box } = show(rows);
    expect(box.closest('.data-panel')).toBeNull();
    expect(screen.getByTestId('code').dataset.theme).toBe(code);
  });

  it('switching the page repaints code that is already open', () => {
    // The editor cannot read css variables, so without a new theme name it keeps the old colours.
    show(rows);
    const { result } = renderHook(() => useTheme());
    act(() => result.current.set('night'));
    expect(screen.getByTestId('code').dataset.theme).toBe('rql-night');
    act(() => result.current.set('day'));
    expect(screen.getByTestId('code').dataset.theme).toBe('rql-day');
  });

  it('has Run and its shortcut in the title bar, above the code', () => {
    // A bar below the code separates the code from its result.
    const { box } = show(rows);
    const run = screen.getByRole('button', { name: /^run/i });
    expect(run.textContent).toMatch(/ctrl\+enter/i);
    expect(box.querySelector('.rdb-snippet__header')!.contains(run)).toBe(true);
    expect(screen.queryAllByText(/ctrl\+enter to run/i)).toEqual([]);
  });

  it('shows row count and time above the rows after a run', async () => {
    // The time must be the measured one, never a constant.
    const { execute } = show(rows);
    fireEvent.click(screen.getByRole('button', { name: /^run/i }));
    const count = await screen.findByText('3 rows');
    expect(execute).toHaveBeenCalledWith('from t');
    expect(screen.getByText('2 ms')).toBeTruthy();
    expect(count.compareDocumentPosition(screen.getAllByRole('table')[0]) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('says 1 row, not 1 rows', async () => {
    // One row is the most common result, so a wrong plural shows everywhere.
    show({ success: true, data: [{ id: 1 }], executionTime: 0 });
    fireEvent.click(screen.getByRole('button', { name: /^run/i }));
    expect(await screen.findByText('1 row')).toBeTruthy();
  });

  it('says 0 rows once for an empty result', async () => {
    // Without a line the reader cannot tell an empty result from a run that never happened.
    show({ success: true, data: [], executionTime: 1 });
    fireEvent.click(screen.getByRole('button', { name: /^run/i }));
    expect(await screen.findAllByText(/0 rows/)).toHaveLength(1);
  });

  it('shows no row count for an error', async () => {
    // "0 rows" beside an error would read as a query that worked.
    show({ success: false, error: 'unknown table', executionTime: 1 });
    fireEvent.click(screen.getByRole('button', { name: /^run/i }));
    expect(await screen.findByText(/unknown table/)).toBeTruthy();
    expect(screen.queryByText(/\d+ rows?/)).toBeNull();
  });

  it('has no Run button when it is read only', () => {
    // A read only example must never run.
    show(rows, true);
    expect(screen.queryByRole('button', { name: /^run/i })).toBeNull();
  });

  it('only the expanded example changes to the fullscreen layout', () => {
    // If the others follow, every editor on the page loads again on each click.
    const [first, second] = [show(rows).box, show(rows).box];
    const expand = (element: Element | null) => act(() => {
      Object.defineProperty(document, 'fullscreenElement', { value: element, configurable: true });
      document.dispatchEvent(new Event('fullscreenchange'));
    });
    expand(first);
    expect(first.classList.contains('rdb-snippet--fullscreen')).toBe(true);
    expect(second.classList.contains('rdb-snippet--fullscreen')).toBe(false);
    expand(null);
    expect(first.classList.contains('rdb-snippet--fullscreen')).toBe(false);
  });
});
