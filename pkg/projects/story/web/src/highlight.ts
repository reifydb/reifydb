// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {highlightCode, classHighlighter} from '@lezer/highlight'
import {parser} from '@lezer/rust'

export type Segment = [text: string, cls: string]

export function highlight(code: string): Segment[][] {
    const out: Segment[][] = [[]]
    highlightCode(
        code,
        parser.parse(code),
        classHighlighter,
        (text, cls) => out[out.length - 1]!.push([text, cls]),
        () => out.push([]),
    )
    return out
}
