// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair} from ".";
import {NONE_VALUE} from "../constant";

export class Int128Value implements Value {
    readonly type: Type = "Int128" as const;
    public readonly value: bigint;

    private static readonly MIN_VALUE = BigInt("-170141183460469231731687303715884105728");
    private static readonly MAX_VALUE = BigInt("170141183460469231731687303715884105727");

    constructor(value: bigint | number | string) {
        if (value === undefined) {
            throw new Error(`Int128 value must be defined, a none is carried by NoneValue`);
        }
        let bigintValue: bigint;
        
        if (typeof value === 'string') {
            try {
                bigintValue = BigInt(value);
            } catch (e) {
                throw new Error(`Int128 value must be a valid integer, got ${value}`);
            }
        } else if (typeof value === 'number') {
            bigintValue = BigInt(Math.trunc(value));
        } else {
            bigintValue = value;
        }
        
        if (bigintValue < Int128Value.MIN_VALUE || bigintValue > Int128Value.MAX_VALUE) {
            throw new Error(`Int128 value must be between ${Int128Value.MIN_VALUE} and ${Int128Value.MAX_VALUE}, got ${bigintValue}`);
        }
        this.value = bigintValue;
    }

    static parse(str: string): Int128Value {
        const trimmed = str.trim();
        if (trimmed === '' || trimmed === NONE_VALUE) {
            throw new Error(`Cannot parse "${str}" as Int128`);
        }
        
        let value: bigint;
        try {
            value = BigInt(trimmed);
        } catch (e) {
            throw new Error(`Cannot parse "${str}" as Int128`);
        }
        
        if (value < Int128Value.MIN_VALUE || value > Int128Value.MAX_VALUE) {
            throw new Error(`Int128 value must be between ${Int128Value.MIN_VALUE} and ${Int128Value.MAX_VALUE}, got ${value}`);
        }
        
        return new Int128Value(value);
    }

    valueOf(): bigint {
        return this.value;
    }

    toString(): string {
        return this.value.toString();
    }

    /**
     * Compare two Int128 values for equality
     */
    equals(other: Value): boolean {
        if (other.type !== this.type) {
            return false;
        }
        
        const otherInt = other as Int128Value;
        return this.value === otherInt.value;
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