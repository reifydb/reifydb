// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair} from ".";
import {NONE_VALUE} from "../constant";

export class Float32Value implements Value {

    private static readonly MAX_VALUE = 3.4028235e+38;
    private static readonly MIN_VALUE = -3.4028235e+38;
    private static readonly MIN_POSITIVE = 1.175494e-38;

    readonly type: Type = "Float32" as const;
    public readonly value: number;

    constructor(value: number) {
        if (value === undefined) {
            throw new Error(`Float32 value must be defined, a none is carried by NoneValue`);
        }
        if (typeof value !== 'number') {
            throw new Error(`Float32 value must be a number, got ${typeof value}`);
        }

        if (Number.isNaN(value) || !Number.isFinite(value)) {
            throw new Error(`Float32 value must be finite, got ${value}`);
        }

        if (value !== 0 && Math.abs(value) < Float32Value.MIN_POSITIVE) {
            this.value = 0;
        } else if (value > Float32Value.MAX_VALUE) {
            throw new Error(`Float32 overflow: value ${value} exceeds maximum ${Float32Value.MAX_VALUE}`);
        } else if (value < Float32Value.MIN_VALUE) {
            throw new Error(`Float32 underflow: value ${value} exceeds minimum ${Float32Value.MIN_VALUE}`);
        } else {
            const float32Array = new Float32Array(1);
            float32Array[0] = value;
            this.value = float32Array[0];
        }
    }

    static parse(str: string): Float32Value {
        const trimmed = str.trim();
        if (trimmed === '' || trimmed === NONE_VALUE) {
            throw new Error(`Cannot parse "${str}" as Float32`);
        }

        const num = Number(trimmed);

        if (Number.isNaN(num)) {
            throw new Error(`Cannot parse "${str}" as Float32`);
        }

        return new Float32Value(num);
    }

    valueOf(): number {
        return this.value;
    }

    toString(): string {
        for (let digits = 1; digits <= 9; digits++) {
            const short = Number(this.value.toPrecision(digits));
            if (Math.fround(short) === this.value) return short.toString();
        }
        return this.value.toString();
    }

    /**
     * Compare two Float32 values for equality with limited precision
     */
    equals(other: Value): boolean {
        if (other.type !== this.type) {
            return false;
        }
        
        const otherFloat = other as Float32Value;
        if (this.value === undefined || otherFloat.value === undefined) {
            return this.value === otherFloat.value;
        }
        
        // For Float32, use approximate comparison due to limited precision
        const epsilon = 1e-6; // Float32 has about 7 decimal digits of precision
        return Math.abs(this.value - otherFloat.value) <= epsilon;
    }

    toJSON(): string {
        return this.toString();
    }

    encode(): TypeValuePair {
        return {
            type: this.type,
            value: this.toString()
        };
    }

}