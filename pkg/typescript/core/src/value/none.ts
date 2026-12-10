// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair, isOptionType} from ".";
import {NONE_VALUE} from "../constant";
import {describeType} from "./describe-type";

export class NoneValue implements Value {
    public readonly innerType: Type;

    constructor(innerType: Type) {
        this.innerType = innerType;
    }

    get type(): Type {
        return this.innerType;
    }

    isNone(): boolean {
        return true;
    }

    toString(): string {
        return 'none';
    }

    valueOf(): undefined {
        return undefined;
    }

    get value(): undefined {
        return undefined;
    }

    equals(other: Value): boolean {
        return other instanceof NoneValue && describeType(this.innerType) === describeType(other.innerType);
    }

    compare(other: NoneValue): number {
        const left = describeType(this.innerType);
        const right = describeType(other.innerType);
        return left === right ? 0 : left < right ? -1 : 1;
    }

    toJSON(): null {
        return null;
    }

    encode(): TypeValuePair {
        if (isOptionType(this.innerType)) {
            throw new Error('`Option` cannot hold an optional type');
        }
        return {
            type: {Option: this.innerType},
            value: NONE_VALUE
        };
    }
}
