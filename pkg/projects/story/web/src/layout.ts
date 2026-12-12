// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type {Rect} from './camera'

const GAP_X = 120, GAP_Y = 24

export type Placed = {lane: number, rect: Rect, gone: boolean}

export function flowLane(nodes: Placed[], lane: number) {
    const list = nodes.filter(n => !n.gone && n.lane === lane).sort((a, b) => a.rect.y - b.rect.y)
    for (let i = 1; i < list.length; i++) {
        const prev = list[i - 1]!.rect, r = list[i]!.rect
        if (r.y < prev.y + prev.h + GAP_Y) r.y = prev.y + prev.h + GAP_Y
    }
}

export function laneXs(nodes: Placed[]) {
    const live = nodes.filter(n => !n.gone)
    const lanes = live.map(n => n.lane)
    const lo = Math.min(0, ...lanes), hi = Math.max(0, ...lanes)
    const width = (l: number) => Math.max(640, ...live.filter(n => n.lane === l).map(n => n.rect.w))
    const xs = new Map<number, number>([[0, 0]])
    for (let l = 1; l <= hi; l++) xs.set(l, xs.get(l - 1)! + width(l - 1) + GAP_X)
    for (let l = -1; l >= lo; l--) xs.set(l, xs.get(l + 1)! - width(l) - GAP_X)
    for (const n of live) n.rect.x = xs.get(n.lane)!
}
