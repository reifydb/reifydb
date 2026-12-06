// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {
    BlobValue,
    BooleanValue,
    DateValue,
    DateTimeValue,
    Float4Value,
    Float64Value, Int128Value,
    Int1Value,
    Int2Value,
    Int4Value, Int64Value,
    DurationValue,
    TimeValue,
    Uint128Value, Uint1Value, Uint2Value, Uint4Value, Uint64Value,
    NoneValue,
    Utf8Value,
    Uuid4Value,
    Uuid7Value
} from "../../src/value";


describe('NONE_VALUE parsing', () => {
    const noneString = "⟪none⟫";

    it('should reject NONE_VALUE for Blob', () => {
        // a non-option Blob must always be defined, so the none marker is not a Blob value
        expect(() => BlobValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Boolean', () => {
        // a non-option Boolean must always be defined, so the none marker is not a Boolean value
        expect(() => BooleanValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Utf8', () => {
        // a non-option Utf8 must always be defined, so the none marker is not a Utf8 value
        expect(() => Utf8Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Float4', () => {
        // a non-option Float4 must always be defined, so the none marker is not a Float4 value
        expect(() => Float4Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Float64', () => {
        // a non-option Float64 must always be defined, so the none marker is not a Float64 value
        expect(() => Float64Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int1', () => {
        // a non-option Int1 must always be defined, so the none marker is not a Int1 value
        expect(() => Int1Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int2', () => {
        // a non-option Int2 must always be defined, so the none marker is not a Int2 value
        expect(() => Int2Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int4', () => {
        // a non-option Int4 must always be defined, so the none marker is not a Int4 value
        expect(() => Int4Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int64', () => {
        // a non-option Int64 must always be defined, so the none marker is not a Int64 value
        expect(() => Int64Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int128', () => {
        // a non-option Int128 must always be defined, so the none marker is not a Int128 value
        expect(() => Int128Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint1', () => {
        // a non-option Uint1 must always be defined, so the none marker is not a Uint1 value
        expect(() => Uint1Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint2', () => {
        // a non-option Uint2 must always be defined, so the none marker is not a Uint2 value
        expect(() => Uint2Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint4', () => {
        // a non-option Uint4 must always be defined, so the none marker is not a Uint4 value
        expect(() => Uint4Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint64', () => {
        // a non-option Uint64 must always be defined, so the none marker is not a Uint64 value
        expect(() => Uint64Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint128', () => {
        // a non-option Uint128 must always be defined, so the none marker is not a Uint128 value
        expect(() => Uint128Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Date', () => {
        // a non-option Date must always be defined, so the none marker is not a Date value
        expect(() => DateValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Time', () => {
        // a non-option Time must always be defined, so the none marker is not a Time value
        expect(() => TimeValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for DateTime', () => {
        // a non-option DateTime must always be defined, so the none marker is not a DateTime value
        expect(() => DateTimeValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Duration', () => {
        // a non-option Duration must always be defined, so the none marker is not a Duration value
        expect(() => DurationValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uuid4', () => {
        // a non-option Uuid4 must always be defined, so the none marker is not a Uuid4 value
        expect(() => Uuid4Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uuid7', () => {
        // a non-option Uuid7 must always be defined, so the none marker is not a Uuid7 value
        expect(() => Uuid7Value.parse(noneString)).toThrow();
    });

    it('should parse NONE_VALUE for NoneValue', () => {
        const noneValue = NoneValue.parse(noneString);
        expect(noneValue.value).toBeUndefined();
        expect(noneValue.type).toBe('None');
    });
});
