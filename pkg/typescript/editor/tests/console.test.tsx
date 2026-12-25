// @vitest-environment jsdom
// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, renderHook, screen, within } from '@testing-library/react';
import { Console } from '../src/components/console';
import { useTheme } from '@reifydb/ui';
import type { ExecutionResult } from '../src/types';

vi.mock('@monaco-editor/react', () => ({
  default: ({ value, theme }: { value: string; theme: string }) => createElement('pre', { 'data-testid': 'code', 'data-theme': theme }, value),
}));

beforeEach(() => localStorage.clear());
vi.setConfig({ testTimeout: 3000 });
afterEach(() => {
  cleanup();
  localStorage.clear();
  delete document.documentElement.dataset.theme;
});

function show(result: ExecutionResult) {
  const { container } = render(createElement(Console, { executor: { execute: async () => result }, initialCode: 'from t' }));
  return container.firstElementChild as HTMLElement;
}

const run = () => fireEvent.click(screen.getByRole('button', { name: /^run/i }));
const rows: ExecutionResult = { success: true, data: [{ id: 1 }, { id: 2 }], executionTime: 12 };

describe('console', () => {
  it.each([['day', 'rql-day'], ['night', 'rql-night']] as const)('by %s the box and the code follow the page', (theme, code) => {
    // A box that is forced dark leaves dark bars around light code.
    document.documentElement.dataset.theme = theme;
    const box = show(rows);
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

  it('shows the shortcut inside the Run button only', () => {
    // A second hint far from the button is the one people miss.
    show(rows);
    expect(screen.getByRole('button', { name: /^run/i }).textContent).toMatch(/ctrl\+enter/i);
    expect(screen.queryAllByText(/ctrl\+enter to run/i)).toEqual([]);
  });

  it('shows count, time and copy buttons in the tab bar, not after the rows', async () => {
    // Inside the scrolling part they are out of sight for every long result.
    const box = show(rows);
    run();
    await screen.findByText('2 rows');
    const bar = within(box.querySelector<HTMLElement>('.rdb-tabs')!);
    expect(bar.getByText('2 rows')).toBeTruthy();
    expect(bar.getByText('12 ms')).toBeTruthy();
    expect(bar.getByRole('button', { name: /copy csv/i })).toBeTruthy();
    expect(bar.getByRole('button', { name: /copy json/i })).toBeTruthy();
    expect(screen.getAllByText('2 rows')).toHaveLength(1);
  });

  it('copies the shown rows', async () => {
    // A button that copies an older result gives wrong data without a sign.
    const writeText = vi.fn(async () => {});
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText } });
    show(rows);
    run();
    fireEvent.click(await screen.findByRole('button', { name: /copy csv/i }));
    expect(writeText).toHaveBeenCalledWith('id\n1\n2');
    vi.unstubAllGlobals();
  });

  it('hides count and copy buttons on the history tab and after an error', async () => {
    // Beside the history list the count would read as the number of old queries.
    show(rows);
    run();
    await screen.findByText('2 rows');
    fireEvent.click(screen.getByRole('button', { name: /history/i }));
    expect(screen.queryByText('2 rows')).toBeNull();
    expect(screen.queryByRole('button', { name: /copy csv/i })).toBeNull();
    cleanup();
    show({ success: false, error: 'unknown table', executionTime: 1 });
    run();
    expect(await screen.findByText(/unknown table/)).toBeTruthy();
    expect(screen.queryByText(/\d+ rows?$/)).toBeNull();
    expect(screen.queryByRole('button', { name: /copy csv/i })).toBeNull();
  });
});
