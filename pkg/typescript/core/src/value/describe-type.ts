// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
import {Type, digestTypeName, fixedPointTypeName, isDigestType, isEnumType, isFixedPointType, isListType, isOptionType, isRecordType} from '.';

export function describeType(t: Type): string {
    if (isDigestType(t)) {
        return digestTypeName(t);
    }
    if (isFixedPointType(t)) {
        return fixedPointTypeName(t);
    }
    if (isOptionType(t)) {
        return `Option(${describeType(t.Option)})`;
    }
    if (isListType(t)) {
        return `List(${describeType(t.List)})`;
    }
    if (isRecordType(t)) {
        return `Record(${t.Record.map(field => `${field.name}: ${describeType(field.type)}`).join(', ')})`;
    }
    if (isEnumType(t)) {
        return `Enum(${t.Enum})`;
    }
    return t;
}
