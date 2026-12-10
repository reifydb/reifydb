// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, Value, TypeValuePair, isOptionType} from ".";
import {NONE_VALUE} from "../constant";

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
        if (!(other instanceof NoneValue)) {
            return false;
        }
        return true;
    }

    compare(other: NoneValue): number {
        return 0;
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
