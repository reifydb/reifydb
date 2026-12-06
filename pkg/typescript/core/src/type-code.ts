// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export const TYPE_CODE = {
    None: 0,
    Boolean: 1,
    Float32: 2,
    Float64: 3,
    Int8: 4,
    Int16: 5,
    Int32: 6,
    Int64: 7,
    Int128: 8,
    Utf8: 9,
    Uint8: 10,
    Uint16: 11,
    Uint32: 12,
    Uint64: 13,
    Uint128: 14,
    Date: 15,
    DateTime: 16,
    Time: 17,
    Duration: 18,
    IdentityId: 19,
    Uuid4: 20,
    Uuid7: 21,
    Blob: 22,
    Decimal: 23,
    Any: 24,
    DictionaryId: 25,
    Type: 26,
    List: 27,
    Record: 28,
    Tuple: 29,
    Digest: 30,
    Enum: 31,
} as const;

export type TypeName = keyof typeof TYPE_CODE;

const CODE_TO_NAME: Record<number, TypeName> = Object.fromEntries(
    Object.entries(TYPE_CODE).map(([k, v]) => [v, k as TypeName])
);

export function typeNameFromCode(code: number): TypeName {
    const name = CODE_TO_NAME[code];
    if (!name) throw new Error(`Unknown type code: ${code}`);
    return name;
}
