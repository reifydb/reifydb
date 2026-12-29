// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { expect } from 'vitest';
import type {Value} from "@reifydb/core";

/**
 * Validates a single-result-set, single-row JSON result with expected value and type
 */
export function expectSingleResult<T>(
    results: any,
    expectedValue: T,
    expectedType: string,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);
    expect(results[0][0][fieldName]).toBe(expectedValue);
    expect(typeof results[0][0][fieldName]).toBe(expectedType);
}

/**
 * Validates a single-result-set, single-row JSON result for string date values
 * (JSON format returns dates as ISO strings, not Date objects)
 */
export function expectSingleDateResult(
    results: any,
    expectedValue: string,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);

    const result = results[0][0][fieldName];
    expect(typeof result).toBe('string');
    expect(result).toBe(expectedValue);
}

/**
 * Validates a single-result-set, single-row JSON result for null values
 */
export function expectSingleNullResult(
    results: any,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);
    expect(results[0][0][fieldName]).toBeNull();
}

/**
 * Validates a single-result-set, single-row result for Value object results
 */
export function expectSingleValueResult(
    results: readonly {result: Value}[][],
    expectedValue: Value
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);

    const actualValue = results[0][0].result;

    expect(expectedValue.equals(actualValue)).toBe(true);
}
