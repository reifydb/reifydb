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
    local?: Map<string, number>,
}

export const nestKey = (path: string, line: number, to: string) => `${path}|${line}>${to}`

const link = (to: string, path: string, line: number, cls: string, inner: string, span = '') =>
    `<a class="call${cls}" data-to="${esc(to)}" data-path="${esc(path)}" data-line="${line}"${span}>${inner}</a>`

const IDENT = /[A-Za-z0-9_]/
const PAIRS: Record<string, string> = {')': '(', ']': '[', '>': '<'}

function back(text: string, i: number): number {
    const close = text[i - 1]!, open = PAIRS[close]!
    let depth = 0
    for (let j = i - 1; j >= 0; j--) {
        if (text[j] === close) depth++
        else if (text[j] === open && --depth === 0) return j
    }
    return i
}

function forward(text: string, i: number, open: string, close: string): number {
    let depth = 0
    for (let j = i; j < text.length; j++) {
        if (text[j] === open) depth++
        else if (text[j] === close && --depth === 0) return j + 1
    }
    return text.length
}

export function callSpan(text: string, start: number, len: number): [number, number] {
    let s = start
    for (;;) {
        const sep = text[s - 1] === '.' ? 1 : text.slice(s - 2, s) === '::' ? 2 : 0
        if (!sep) break
        let j = s - sep
        while (text[j - 1] === '?') j--
        while (text[j - 1] === ')' || text[j - 1] === ']' || text[j - 1] === '>') j = back(text, j)
        let k = j
        while (k > 0 && IDENT.test(text[k - 1]!)) k--
        if (k === j && j === s - sep) break
        s = k
    }
    let e = start + len
    if (text.startsWith('::<', e)) e = forward(text, e + 2, '<', '>')
    if (text[e] === '(') e = forward(text, e, '(', ')')
    return [s, e]
}

function line(segs: Segment[], calls: Call[], path: string, open: Nested, local: Map<string, number> | undefined, ln: number): string {
    let html = '', col = 0, next = 0
    const sorted = [...calls].sort((a, b) => a[2] - b[2])
    const full = segs.map(x => x[0]).join('')
    for (const [text, cls] of segs) {
        let rest = text
        while (rest.length) {
            const call = sorted[next]
            if (call && col >= call[2] && col < call[2] + call[3]) {
                const take = Math.min(rest.length, call[2] + call[3] - col)
                const on = open.has(nestKey(path, call[1], call[0])) ? ' on' : ''
                const [ss, se] = callSpan(full, call[2], call[3])
                html += link(call[0], path, call[1], on, `<span class="${cls}">${esc(rest.slice(0, take))}</span>`, ` data-s="${ss}" data-e="${se}"`)
                rest = rest.slice(take); col += take
                if (col >= call[2] + call[3]) {
                    next++
                    const at = local?.get(call[0])
                    if (at !== undefined) html += `<span class="jump ${at < ln ? 'up' : 'down'}" data-jump="${esc(call[0])}" title="in this card"></span>`
                }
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
        let out = `<div class="cl"><span class="ln">${ln}</span><span class="tx">${line(segs, shifted, o.path, o.open, o.local, ln)}</span><span class="ln rn">${ln}</span></div>`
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
    sections: Loaded[],
    open: Nested,
    controls: (id: string) => string,
}

export function fileCard(f: FileCard): string {
    const secs = [...f.sections].sort((a, b) => a.fn[4] - b.fn[4])
    let h = `<div class="fh file-h"><span class="nm">${esc(f.file)}</span><span class="file">${secs.length} fn${secs.length === 1 ? '' : 's'}</span></div>`
    const o: CardOpts = {path: '', open: f.open, stack: [], controls: '', local: new Map(secs.map(l => [l.fn[0], l.fn[4]]))}
    secs.forEach(l => {
        const [id, , , , first, last, isTest] = l.fn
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
