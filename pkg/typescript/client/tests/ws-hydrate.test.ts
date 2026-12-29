// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {CONTENT_TYPE_RESULTS} from '../src/content-types';
import {dispatchChange} from '../src/ephemeral-subscription-decode';
import {rbcf} from '../src/rbcf';
import {encodeEphemeralSubscribeOptions} from '../src/types';
import type {EphemeralSubscriptionCallbacks} from '../src/types';

function result(op: number, ...ids: number[]) {
    return {op, columns: [{name: 'id', type: {id: 'Int32'}, payload: ids.map(String)}]};
}

function record(names: (keyof EphemeralSubscriptionCallbacks)[]) {
    const seen: [string, number[]][] = [];
    const errors: string[] = [];
    const callbacks: EphemeralSubscriptionCallbacks = {onError: error => errors.push(error.message)};
    for (const name of names) {
        (callbacks as any)[name] = (rows: any[]) => seen.push([name, rows.map(row => Number(row.id))]);
    }
    return {target: {callbacks}, seen, errors};
}

describe('the row options', () => {
    it('are passed on as given', () => {
        // Swapped options would start with the limit and cap at the start.
        expect(encodeEphemeralSubscribeOptions({hydrate: 50, maxRows: 100})).toEqual({hydrate: 50, maxRows: 100});
    });

    it('are left out when not given, so the server decides', () => {
        // A client default would start every plain subscription with rows nobody asked for.
        expect(encodeEphemeralSubscribeOptions()).toEqual({});
        expect(encodeEphemeralSubscribeOptions({hydrate: 50})).toEqual({hydrate: 50});
        expect(encodeEphemeralSubscribeOptions({maxRows: 10})).toEqual({maxRows: 10});
    });

    it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY])('refuse %s before anything is sent', value => {
        // NaN and infinity turn into none in JSON, which the server would read as not given.
        expect(() => encodeEphemeralSubscribeOptions({hydrate: value})).toThrow(/hydrate/);
        expect(() => encodeEphemeralSubscribeOptions({maxRows: value})).toThrow(/maxRows/);
    });
});

describe('enter and leave', () => {
    it('reach their own callbacks in the order of the message', () => {
        // The leave must be seen before the enter, otherwise the client holds more rows than the limit.
        const {target, seen, errors} = record(['onInsert', 'onUpdate', 'onRemove', 'onEnter', 'onLeave']);
        dispatchChange(target, CONTENT_TYPE_RESULTS, {results: [result(5, 1), result(4, 7), result(1, 8), result(2, 7), result(3, 8)]});
        expect(errors).toEqual([]);
        expect(seen).toEqual([['onLeave', [1]], ['onEnter', [7]], ['onInsert', [8]], ['onUpdate', [7]], ['onRemove', [8]]]);
    });

    it('never fall back to onInsert or onRemove', () => {
        // A caller that treats remove as deleted would delete a row that still exists.
        const {target, seen, errors} = record(['onInsert', 'onUpdate', 'onRemove']);
        dispatchChange(target, CONTENT_TYPE_RESULTS, {results: [result(5, 1), result(4, 7)]});
        expect(errors).toEqual([]);
        expect(seen).toEqual([]);
    });

    it('leave the first unknown op an error', () => {
        const {target, seen, errors} = record(['onInsert', 'onEnter', 'onLeave']);
        dispatchChange(target, CONTENT_TYPE_RESULTS, {results: [result(6, 1)]});
        expect(seen).toEqual([]);
        expect(errors).toEqual(['Unknown change op 6']);
    });

    it.each([4, 5] as const)('survive the binary format as op %s', op => {
        // The binary decoder has its own op range, so it can refuse what the JSON path accepts.
        expect(rbcf.decode(rbcf.encode([{columns: [], op}]))[0].op).toBe(op);
    });
});
