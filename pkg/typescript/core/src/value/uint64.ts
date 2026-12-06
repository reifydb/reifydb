// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair} from ".";
import {NONE_VALUE} from "../constant";

export class Uint64Value implements Value {
    readonly type: Type = "Uint64" as const;
    public readonly value: bigint;

    private static readonly MIN_VALUE = BigInt(0);
    private static readonly MAX_VALUE = BigInt("18446744073709551615");

    constructor(value: bigint | number) {
        if (value === undefined) {
            throw new Error(`Uint64 value must be defined, a none is carried by NoneValue`);
        }
        const bigintValue = typeof value === 'number' ? BigInt(Math.trunc(value)) : value;
        
        if (bigintValue < Uint64Value.MIN_VALUE || bigintValue > Uint64Value.MAX_VALUE) {
            throw new Error(`Uint64 value must be between ${Uint64Value.MIN_VALUE} and ${Uint64Value.MAX_VALUE}, got ${bigintValue}`);
        }
        this.value = bigintValue;
    }

    static parse(str: string): Uint64Value {
        const trimmed = str.trim();
        if (trimmed === '' || trimmed === NONE_VALUE) {
            throw new Error(`Cannot parse "${str}" as Uint64`);
        }
        
        let value: bigint;
        try {
            value = BigInt(trimmed);
        } catch (e) {
            throw new Error(`Cannot parse "${str}" as Uint64`);
        }
        
        if (value < Uint64Value.MIN_VALUE || value > Uint64Value.MAX_VALUE) {
            throw new Error(`Uint64 value must be between ${Uint64Value.MIN_VALUE} and ${Uint64Value.MAX_VALUE}, got ${value}`);
        }
        
        return new Uint64Value(value);
    }

    valueOf(): bigint {
        return this.value;
    }

    toNumber(): number | undefined {
        if (this.value === undefined) return undefined;
        return Number(this.value);
    }

    toString(): string {
        return this.value.toString();
    }

    /**
     * Compare two Uint64 values for equality
     */
    equals(other: Value): boolean {
        if (other.type !== this.type) {
            return false;
        }
        
        const otherUint = other as Uint64Value;
        return this.value === otherUint.value;
    }

    toJSON(): string {
        return this.value.toString();
    }

    encode(): TypeValuePair {
        return {
            type: this.type,
            value: this.toString()
        };
    }
}