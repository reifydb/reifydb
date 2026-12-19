// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {readDiagnostic, SourcedDiagnostic} from '../src';

describe('readDiagnostic', () => {
    it('cuts the fragment text by UTF-8 byte range, not by UTF-16 index', () => {
        // "é" is 2 bytes, so string.slice(15, 19) would return "rix" instead of "prix".
        const raw: SourcedDiagnostic = {
            sources: ['from café map prix'],
            value: {
                code: 'TEST_001',
                message: 'unknown column',
                notes: [],
                fragment: {Statement: {sourceId: 0, range: {start: 15, end: 19}, line: 1, column: 15}},
            },
        };

        expect(readDiagnostic(raw).fragment).toEqual({text: 'prix', line: 1, column: 15});
    });

    it('resolves the fragment of every cause against the same sources table', () => {
        // The cause shares the table; reading it as bare would lose the inner fragment text.
        const raw: SourcedDiagnostic = {
            sources: ['from t', 'map x'],
            value: {
                code: 'OUTER',
                message: 'outer',
                notes: [],
                fragment: {Statement: {sourceId: 0, range: {start: 5, end: 6}, line: 1, column: 6}},
                cause: {
                    code: 'INNER',
                    message: 'inner',
                    notes: [],
                    fragment: {Statement: {sourceId: 1, range: {start: 4, end: 5}, line: 1, column: 5}},
                },
            },
        };

        const diagnostic = readDiagnostic(raw);

        expect(diagnostic.fragment).toEqual({text: 't', line: 1, column: 6});
        expect(diagnostic.cause?.code).toBe('INNER');
        expect(diagnostic.cause?.fragment).toEqual({text: 'x', line: 1, column: 5});
    });

    it('reads an internal fragment as its text with no place', () => {
        // Internal text has no query position, so a line or column here would point at the wrong spot.
        const raw: SourcedDiagnostic = {
            sources: [],
            value: {code: 'TEST_002', message: 'internal', notes: [], fragment: {Internal: {text: 'sum'}}},
        };

        expect(readDiagnostic(raw).fragment).toEqual({text: 'sum'});
    });
});
