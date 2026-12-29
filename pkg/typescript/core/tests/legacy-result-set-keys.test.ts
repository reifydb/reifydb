// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { describe, expect, it } from 'vitest';
import { columnsToRows } from '../src/decoder';
import { envelopesToResults, resultsFromWire } from '../src/value';

const COLUMNS = [{ name: 'id', type: { id: 'Int32' }, payload: ['1'] }];

describe('resultsFromWire rejects the legacy result set keys', () => {
    it.each(['row_numbers', 'created_at', 'updated_at', 'time'])('rejects a non-empty %s', (key) => {
        // Rust rejects these keys, so a client that reads them would decode a result set the server side refuses
        expect(() => resultsFromWire([{ columns: COLUMNS, [key]: [1] }]))
            .toThrow(`result set key ${key} is not supported, system columns travel as # columns`);
    });

    it.each(['row_numbers', 'created_at', 'updated_at', 'time'])('rejects an empty %s', (key) => {
        // Rust refuses the key whatever it holds, so an empty one must fail here too
        expect(() => resultsFromWire([{ columns: COLUMNS, [key]: [] }]))
            .toThrow(`result set key ${key} is not supported, system columns travel as # columns`);
    });
});

describe('#rownum keeps travelling as a column', () => {
    it('envelopesToResults still turns a #rownum cell into the row number of the row', () => {
        // #rownum is the one system column that is always sent, so rejecting legacy keys must not break it
        const [result] = envelopesToResults([{
            types: { id: { id: 'Int32' } },
            rows: [{ id: '7', '#rownum': 1 }, { id: '8', '#rownum': 2 }],
        }]);
        const rows = columnsToRows(result.columns, result.row_numbers);
        expect(rows.map((row: any) => row['#rownum'])).toEqual([1, 2]);
    });
});
