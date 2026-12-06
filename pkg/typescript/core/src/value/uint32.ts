// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair} from ".";
import {NONE_VALUE} from "../constant";

export class Uint32Value implements Value {
    readonly type: Type = "Uint32" as const;
    public readonly value: number;

    private static readonly MIN_VALUE = 0;
    private static readonly MAX_VALUE = 4294967295;

    constructor(value: number) {
        if (value === undefined) {
            throw new Error(`Uint32 value must be defined, a none is carried by NoneValue`);
        }
        if (!Number.isInteger(value)) {
            throw new Error(`Uint32 value must be an integer, got ${value}`);
        }
        if (value < Uint32Value.MIN_VALUE || value > Uint32Value.MAX_VALUE) {
            throw new Error(`Uint32 value must be between ${Uint32Value.MIN_VALUE} and ${Uint32Value.MAX_VALUE}, got ${value}`);
        }
        this.value = value;
    }

    static parse(str: string): Uint32Value {
        const trimmed = str.trim();
        if (trimmed === '' || trimmed === NONE_VALUE) {
            throw new Error(`Cannot parse "${str}" as Uint32`);
        }
        
        const num = Number(trimmed);
        
        if (isNaN(num)) {
            throw new Error(`Cannot parse "${str}" as Uint32`);
        }
        
        return new Uint32Value(num);
    }

    valueOf(): number {
        return this.value;
    }

    toString(): string {
        return this.value.toString();
    }

    /**
     * Compare two Uint32 values for equality
     */
    equals(other: Value): boolean {
        if (other.type !== this.type) {
            return false;
        }
        
        const otherUint = other as Uint32Value;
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