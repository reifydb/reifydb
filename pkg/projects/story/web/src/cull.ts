// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type {Rect} from './camera'

const CELL = 600

export function createCull() {
    let cells = new Map<string, number[]>()
    const key = (i: number, j: number) => `${i},${j}`
    const span = (a: number, b: number) => {
        const out: number[] = []
        for (let i = Math.floor(a / CELL); i <= Math.floor(b / CELL); i++) out.push(i)
        return out
    }
    function build(rects: Rect[]) {
        cells = new Map()
        rects.forEach((r, id) => {
            for (const i of span(r.x, r.x + r.w)) for (const j of span(r.y, r.y + r.h)) {
                const k = key(i, j)
                const list = cells.get(k)
                if (list) list.push(id); else cells.set(k, [id])
            }
        })
    }
    function query(v: Rect, rects: Rect[]): Set<number> {
        const out = new Set<number>()
        for (const i of span(v.x, v.x + v.w)) for (const j of span(v.y, v.y + v.h)) {
            for (const id of cells.get(key(i, j)) ?? []) {
                const r = rects[id]!
                if (r.x < v.x + v.w && r.x + r.w > v.x && r.y < v.y + v.h && r.y + r.h > v.y) out.add(id)
            }
        }
        return out
    }
    return {build, query}
}

export type Cull = ReturnType<typeof createCull>
