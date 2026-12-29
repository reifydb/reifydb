// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { decode } from "./decode";
import { encode } from "./encode";

export type { WireResultSet, WireColumn } from "./types";
export { RBCF_MAGIC, RBCF_VERSION, TYPE_CODE, typeNameFromCode } from "./format";
export type { TypeName } from "./format";

export const rbcf = {
    encode,
    decode,
};
