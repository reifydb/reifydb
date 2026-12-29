// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import { expect } from 'vitest';
import type {Value} from "@reifydb/core";

/**
 * Validates a single-result-set, single-row result with expected value and type
 * @param results - The result sets from a query/command
 * @param expectedValue - The expected value of the result field
 * @param expectedType - The expected JavaScript type of the result field
 * @param fieldName - The name of the field to check (defaults to 'result')
 */
export function expectSingleResult<T>(
    results: readonly any[] | any[][],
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
 * Validates a single-result-set, single-row result for BigInt values
 * @param results - The result sets from a query/command
 * @param expectedValue - The expected BigInt value
 * @param fieldName - The name of the field to check (defaults to 'result')
 */
export function expectSingleBigIntResult(
    results: readonly any[] | any[][],
    expectedValue: bigint,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);
    expect(results[0][0][fieldName]).toBe(expectedValue);
    expect(typeof results[0][0][fieldName]).toBe('bigint');
}

/**
 * Validates a single-result-set, single-row result for Date values
 * @param results - The result sets from a query/command
 * @param expectedValue - The expected Date value or ISO string
 * @param fieldName - The name of the field to check (defaults to 'result')
 */
export function expectSingleDateResult(
    results: readonly any[] | any[][],
    expectedValue: Date | string,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);

    const result = results[0][0][fieldName];
    expect(result).toBeInstanceOf(Date);

    if (typeof expectedValue === 'string') {
        expect(result.toISOString()).toBe(expectedValue);
    } else {
        expect(result.getTime()).toBe(expectedValue.getTime());
    }
}

/**
 * Validates a single-result-set, single-row result for Uint8Array values
 * @param results - The result sets from a query/command
 * @param expectedValue - The expected Uint8Array value
 * @param fieldName - The name of the field to check (defaults to 'result')
 */
export function expectSingleBlobResult(
    results: readonly any[] | any[][],
    expectedValue: Uint8Array,
    fieldName: string = 'result'
): void {
    expect(results).toHaveLength(1);
    expect(results[0]).toHaveLength(1);

    const result = results[0][0][fieldName];
    expect(result).toBeInstanceOf(Uint8Array);
    expect(result).toEqual(expectedValue);
}

/**
 * Validates a single-result-set, single-row result for Value object results
 * @param results - The result sets from a query/command
 * @param expectedValue - The Value object to compare against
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
