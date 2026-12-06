// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair} from ".";
import {NONE_VALUE} from "../constant";

export class Uint128Value implements Value {
    readonly type: Type = "Uint128" as const;
    public readonly value: bigint;

    private static readonly MIN_VALUE = BigInt(0);
    private static readonly MAX_VALUE = BigInt("340282366920938463463374607431768211455");

    constructor(value: bigint | number | string) {
        if (value === undefined) {
            throw new Error(`Uint128 value must be defined, a none is carried by NoneValue`);
        }
        let bigintValue: bigint;
        
        if (typeof value === 'string') {
            try {
                bigintValue = BigInt(value);
            } catch (e) {
                throw new Error(`Uint128 value must be a valid integer, got ${value}`);
            }
        } else if (typeof value === 'number') {
            bigintValue = BigInt(Math.trunc(value));
        } else {
            bigintValue = value;
        }
        
        if (bigintValue < Uint128Value.MIN_VALUE || bigintValue > Uint128Value.MAX_VALUE) {
            throw new Error(`Uint128 value must be between ${Uint128Value.MIN_VALUE} and ${Uint128Value.MAX_VALUE}, got ${bigintValue}`);
        }
        this.value = bigintValue;
    }

    static parse(str: string): Uint128Value {
        const trimmed = str.trim();
        if (trimmed === '' || trimmed === NONE_VALUE) {
            throw new Error(`Cannot parse "${str}" as Uint128`);
        }
        
        let value: bigint;
        try {
            value = BigInt(trimmed);
        } catch (e) {
            throw new Error(`Cannot parse "${str}" as Uint128`);
        }
        
        if (value < Uint128Value.MIN_VALUE || value > Uint128Value.MAX_VALUE) {
            throw new Error(`Uint128 value must be between ${Uint128Value.MIN_VALUE} and ${Uint128Value.MAX_VALUE}, got ${value}`);
        }
        
        return new Uint128Value(value);
    }

    valueOf(): bigint {
        return this.value;
    }

    toString(): string {
        return this.value.toString();
    }

    /**
     * Compare two Uint128 values for equality
     */
    equals(other: Value): boolean {
        if (other.type !== this.type) {
            return false;
        }
        
        const otherUint = other as Uint128Value;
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