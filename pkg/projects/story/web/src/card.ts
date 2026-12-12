// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type {Call, Loaded} from './data'
import {highlight, type Segment} from './highlight'

export const esc = (s: string) => s.replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'})[c]!)

export const label = (id: string) => id.split('::').slice(-2).join('::')

export type Nested = Map<string, Loaded>

export type CardOpts = {
    path: string,
    open: Nested,
    stack: string[],
    controls: string,
}

export const nestKey = (path: string, line: number, to: string) => `${path}|${line}>${to}`

const link = (to: string, path: string, line: number, cls: string, inner: string) =>
    `<a class="call${cls}" data-to="${esc(to)}" data-path="${esc(path)}" data-line="${line}">${inner}</a>`

function line(segs: Segment[], calls: Call[], path: string, open: Nested): string {
    let html = '', col = 0, next = 0
    const sorted = [...calls].sort((a, b) => a[2] - b[2])
    for (const [text, cls] of segs) {
        let rest = text
        while (rest.length) {
            const call = sorted[next]
            if (call && col >= call[2] && col < call[2] + call[3]) {
                const take = Math.min(rest.length, call[2] + call[3] - col)
                const on = open.has(nestKey(path, call[1], call[0])) ? ' on' : ''
                html += link(call[0], path, call[1], on, `<span class="${cls}">${esc(rest.slice(0, take))}</span>`)
                rest = rest.slice(take); col += take
                if (col >= call[2] + call[3]) next++
                continue
            }
            const stop = call && call[2] > col ? Math.min(rest.length, call[2] - col) : rest.length
            const part = rest.slice(0, stop)
            html += cls ? `<span class="${cls}">${esc(part)}</span>` : esc(part)
            rest = rest.slice(stop); col += stop
        }
    }
    return html
}

function relations(l: Loaded, path: string, open: Nested): string {
    const [, , , kind, first, , , , impls, trait] = l.fn
    const chip = (to: string) => link(to, path, first, open.has(nestKey(path, first, to)) ? ' chip on' : ' chip', esc(label(to)))
    if (kind === 2) {
        const list = impls === 0 ? [] : impls
        return `<div class="rel"><span class="rk">trait method</span>${list.length ? `<span class="rk">impls ${list.length}</span>${list.map(chip).join('')}` : '<span class="rk">no impls in the index</span>'}</div>`
    }
    if (trait !== 0) return `<div class="rel"><span class="rk">implements</span>${chip(trait)}</div>`
    return ''
}

function rowsHtml(body: string[], first: number, calls: Call[], o: CardOpts, stack: string[]): string {
    const indent = Math.min(...body.filter(s => s.trim()).map(s => s.length - s.trimStart().length))
    const code = body.map(s => s.slice(indent).replace(/\t/g, '    ')).join('\n')
    const rows = highlight(code)
    return rows.map((segs, k) => {
        const raw = body[k]!.slice(indent)
        const at = (i: number) => raw.slice(0, i).replace(/\t/g, '    ').length
        const ln = first + k
        const here = calls.filter(c => c[1] === ln && c[3] > 0)
        const shifted = here.map(c => [c[0], c[1], at(c[2] - indent), at(c[2] - indent + c[3]) - at(c[2] - indent)] as Call)
        let out = `<div class="cl"><span class="ln">${ln}</span><span class="tx">${line(segs, shifted, o.path, o.open)}</span><span class="ln rn">${ln}</span></div>`
        out += nests(here.map(c => c[0]), ln, o, stack)
        return out
    }).join('')
}

function fnBody(l: Loaded, o: CardOpts): string {
    const [id, , , , first, last, , calls] = l.fn
    const stack = [...o.stack, id]
    const rel = relations(l, o.path, o.open)
    const relNests = nests([...(l.fn[8] || []), ...(l.fn[9] ? [l.fn[9]] : [])], first, o, stack)
    return `${rel}${relNests}<div class="code">${rowsHtml(l.lines.slice(first - 1, last), first, calls, o, stack)}</div>`
}

export function card(l: Loaded, o: CardOpts): string {
    const [id, , , , first, , isTest] = l.fn
    return `<div class="fh"><span class="nm">${esc(label(id))}</span>${isTest ? '<span class="tag">test</span>' : ''}<span class="file">${esc(l.file)}:${first}</span><span class="sp"></span>${o.controls}</div>${fnBody(l, o)}`
}

export type FileCard = {
    file: string,
    lines: string[],
    sections: Loaded[],
    open: Nested,
    revealed: Set<string>,
    controls: (id: string) => string,
}

export function fileCard(f: FileCard): string {
    const secs = [...f.sections].sort((a, b) => a.fn[4] - b.fn[4])
    let h = `<div class="fh file-h"><span class="nm">${esc(f.file)}</span><span class="file">${secs.length} fn${secs.length === 1 ? '' : 's'}</span></div>`
    const o: CardOpts = {path: '', open: f.open, stack: [], controls: ''}
    secs.forEach((l, k) => {
        const [id, , , , first, last, isTest] = l.fn
        const prev = secs[k - 1]
        if (prev && first > prev.fn[5] + 1) {
            const a = prev.fn[5] + 1, b = first - 1, key = `${a}-${b}`
            h += f.revealed.has(key)
                ? `<div class="code gapcode" data-gap="${key}">${rowsHtml(f.lines.slice(a - 1, b), a, [], o, [])}</div>`
                : `<div class="gap" data-gap="${key}">&#8943; ${b - a + 1} line${b === a ? '' : 's'} &#8943;</div>`
        }
        h += `<div class="sec" data-fn="${esc(id)}"><div class="sh"><span class="nm">${esc(label(id))}</span>${isTest ? '<span class="tag">test</span>' : ''}<span class="file">${first}-${last}</span><span class="sp"></span>${f.controls(id)}</div>${fnBody(l, o)}</div>`
    })
    return h
}

function nests(targets: string[], ln: number, o: CardOpts, stack: string[]): string {
    let out = ''
    for (const to of new Set(targets)) {
        const key = nestKey(o.path, ln, to)
        const inner = o.open.get(key)
        if (!inner) continue
        out += stack.includes(to)
            ? `<div class="nest"><span class="cyc">&#8634; ${esc(label(to))} is already open above</span></div>`
            : `<div class="nest">${card(inner, {path: key, open: o.open, stack, controls: ''})}</div>`
    }
    return out
}
