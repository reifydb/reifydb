// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {describe, expect, it} from 'vitest';
import {
    BlobValue,
    BoolValue,
    DateValue,
    DateTimeValue,
    Float32Value,
    Float64Value, Int128Value,
    Int8Value,
    Int16Value,
    Int32Value, Int64Value,
    DurationValue,
    TimeValue,
    Uint128Value, Uint8Value, Uint16Value, Uint32Value, Uint64Value,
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
        expect(() => BoolValue.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Utf8', () => {
        // a non-option Utf8 must always be defined, so the none marker is not a Utf8 value
        expect(() => Utf8Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Float32', () => {
        // a non-option Float32 must always be defined, so the none marker is not a Float32 value
        expect(() => Float32Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Float64', () => {
        // a non-option Float64 must always be defined, so the none marker is not a Float64 value
        expect(() => Float64Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int8', () => {
        // a non-option Int8 must always be defined, so the none marker is not a Int8 value
        expect(() => Int8Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int16', () => {
        // a non-option Int16 must always be defined, so the none marker is not a Int16 value
        expect(() => Int16Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int32', () => {
        // a non-option Int32 must always be defined, so the none marker is not a Int32 value
        expect(() => Int32Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int64', () => {
        // a non-option Int64 must always be defined, so the none marker is not a Int64 value
        expect(() => Int64Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Int128', () => {
        // a non-option Int128 must always be defined, so the none marker is not a Int128 value
        expect(() => Int128Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint8', () => {
        // a non-option Uint8 must always be defined, so the none marker is not a Uint8 value
        expect(() => Uint8Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint16', () => {
        // a non-option Uint16 must always be defined, so the none marker is not a Uint16 value
        expect(() => Uint16Value.parse(noneString)).toThrow();
    });

    it('should reject NONE_VALUE for Uint32', () => {
        // a non-option Uint32 must always be defined, so the none marker is not a Uint32 value
        expect(() => Uint32Value.parse(noneString)).toThrow();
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
