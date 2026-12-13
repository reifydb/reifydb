// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type {Rect} from './camera'

const GAP_X = 120, GAP_Y = 24, PASSES = 50

export type Placed = {lane: number, rect: Rect, goal: {x: number, y: number}, gone: boolean, want: number}
export type Tie = {from: number, to: number, dy: number, dyTo: number, opened: number}

const openerOf = (l: Tie) => l.opened === l.to ? l.from : l.to

function openers(links: Tie[]): Map<number, Tie> {
    const by = new Map<number, Tie>()
    const under = (i: number, above: number) => {
        for (let k: number | undefined = i; k !== undefined;) {
            if (k === above) return true
            const l = by.get(k)
            k = l && openerOf(l)
        }
        return false
    }
    for (const l of links) if (!under(openerOf(l), l.opened)) by.set(l.opened, l)
    return by
}

function settleLane(nodes: Placed[], lane: number, by: Map<number, Tie>): boolean {
    const list: Placed[] = []
    nodes.forEach((n, i) => {
        if (n.gone || n.lane !== lane) return
        const l = by.get(i)
        if (l) n.want = nodes[openerOf(l)]!.goal.y + (l.opened === l.to ? l.dy - l.dyTo : l.dyTo - l.dy)
        list.push(n)
    })
    list.sort((a, b) => a.want - b.want)
    const blocks: {sum: number, cards: Placed[], at: number[]}[] = []
    const start = (b: {sum: number, cards: Placed[]}) => b.sum / b.cards.length
    let offset = 0
    for (const n of list) {
        let b = {sum: n.want - offset, cards: [n], at: [offset]}
        for (let prev = blocks[blocks.length - 1]; prev && start(prev) > start(b); prev = blocks[blocks.length - 1]) {
            b = {sum: prev.sum + b.sum, cards: [...prev.cards, ...b.cards], at: [...prev.at, ...b.at]}
            blocks.pop()
        }
        blocks.push(b)
        offset += n.rect.h + GAP_Y
    }
    let moved = false
    for (const b of blocks) b.cards.forEach((n, k) => {
        const y = Math.round(start(b) + b.at[k]!)
        if (y !== n.goal.y) { n.goal.y = y; moved = true }
    })
    return moved
}

export function settle(nodes: Placed[], links: Tie[]) {
    const by = openers(links)
    const lanes = [...new Set(nodes.filter(n => !n.gone).map(n => n.lane))].sort((a, b) => Math.abs(a) - Math.abs(b))
    for (let pass = 0; pass < PASSES; pass++) {
        let moved = false
        for (const lane of lanes) if (settleLane(nodes, lane, by)) moved = true
        if (!moved) return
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
    for (const n of live) n.goal.x = xs.get(n.lane)!
}
