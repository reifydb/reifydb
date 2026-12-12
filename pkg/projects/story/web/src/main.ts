// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {createCamera, type Rect} from './camera'
import {esc, fileCard, label, nestKey, type Nested} from './card'
import {createCull} from './cull'
import {createData, type Loaded} from './data'
import {flowLane, laneXs} from './layout'
import {createNear} from './near'
import {createScene} from './scene'

type Caller = {from: string, line: number, isTest: boolean}
type Section = {loaded: Loaded, callers: Caller[]}
type Node = {file: string, lane: number, rect: Rect, gone: boolean, lines: string[], sections: Map<string, Section>, open: Nested, revealed: Set<string>}
type Link = {from: number, to: number, dy: number, dyTo: number, path: string, line: number, toFn: string}

const host = document.getElementById('host')!
const layer = document.getElementById('layer')!
const hud = document.getElementById('hud')!

async function start() {
    const rootId = decodeURIComponent(location.hash.replace(/^#fn\//, ''))
    if (!rootId) {
        hud.textContent = 'open #fn/<fn id>, for example #fn/store_operator::store::walk::Walk::next'
        return
    }
    const data = createData()
    const nodes: Node[] = []
    const rects: Rect[] = []
    const links: Link[] = []
    const scene = await createScene(host, rects)
    const cull = createCull()
    let queued = false
    const req = () => { if (!queued) { queued = true; requestAnimationFrame(frame) } }

    const live = () => nodes.filter(n => !n.gone)
    const openFns = () => new Set(live().flatMap(n => [...n.sections.keys()]))
    const nodeOf = (fnId: string) => nodes.findIndex(n => !n.gone && n.sections.has(fnId))

    function controls(i: number, fnId: string): string {
        const s = nodes[i]!.sections.get(fnId)!, open = openFns()
        const prod = s.callers.filter(c => !c.isTest && !open.has(c.from)).length
        const tests = s.callers.filter(c => c.isTest && !open.has(c.from)).length
        let h = ''
        if (prod) h += `<span class="btn" data-callers="${esc(fnId)}">&#8676; callers ${prod}</span>`
        if (tests) h += `<span class="btn" data-tests="${esc(fnId)}">+ ${tests} tests</span>`
        if (fnId !== rootId) h += `<span class="x" data-close="${esc(fnId)}">&#10005;</span>`
        return h
    }

    const render = (i: number) => {
        const n = nodes[i]!
        return fileCard({file: n.file, lines: n.lines, sections: [...n.sections.values()].map(s => s.loaded), open: n.open, revealed: n.revealed, controls: id => controls(i, id)})
    }

    const linkEl = (el: HTMLElement, l: Link) =>
        el.querySelector<HTMLElement>(`a.call[data-path="${CSS.escape(l.path)}"][data-line="${l.line}"][data-to="${CSS.escape(l.toFn)}"]`)

    function measure(i: number, el: HTMLElement) {
        const r = rects[i]!, z = cam.c.z, box = el.getBoundingClientRect()
        let moved = Math.abs(r.w - el.offsetWidth) >= 1 || Math.abs(r.h - el.offsetHeight) >= 1
        r.w = el.offsetWidth; r.h = el.offsetHeight
        for (const l of links) {
            if (l.from === i) {
                const a = linkEl(el, l)
                const dy = a ? (a.getBoundingClientRect().top - box.top) / z + a.offsetHeight / 2 : 20
                if (Math.abs(dy - l.dy) >= 1) { l.dy = dy; scene.changed(l.to); moved = true }
            }
            if (l.to === i) {
                const s = el.querySelector<HTMLElement>(`.sec[data-fn="${CSS.escape(l.toFn)}"] > .sh`)
                const dy = s ? (s.getBoundingClientRect().top - box.top) / z + s.offsetHeight / 2 : 20
                if (Math.abs(dy - l.dyTo) >= 1) { l.dyTo = dy; scene.changed(l.from); moved = true }
            }
        }
        if (moved) relayout()
    }

    const near = createNear(layer, rects, render, measure)

    function relayout() {
        for (const l of new Set(live().map(n => n.lane))) flowLane(nodes, l)
        laneXs(nodes)
        cull.build(rects)
        near.reposition()
        nodes.forEach((n, i) => { if (!n.gone) scene.changed(i) })
        scene.setEdges(links)
        req()
    }

    const refreshAll = () => nodes.forEach((n, i) => { if (!n.gone) near.refresh(i) })

    function reveal(i: number) {
        const r = rects[i]!, v = cam.view()
        if (r.x >= v.x && r.x + Math.min(r.w, v.w) <= v.x + v.w && r.y >= v.y && r.y + 40 <= v.y + v.h) return
        cam.set(host.clientWidth / 2 - (r.x + Math.min(r.w, 700) / 2) * cam.c.z, 60 - r.y * cam.c.z, cam.c.z)
    }

    async function open(fnId: string, lane: number, y: number): Promise<number> {
        const [loaded, callers] = await Promise.all([data.fn(fnId), data.callers(fnId)])
        const have = nodes.findIndex(n => !n.gone && n.lane === lane && n.file === loaded.file)
        if (have >= 0) {
            nodes[have]!.sections.set(fnId, {loaded, callers})
            near.refresh(have)
            return have
        }
        const rect = {x: 0, y, w: 640, h: 70 + (loaded.fn[5] - loaded.fn[4] + 1) * 19}
        nodes.push({file: loaded.file, lane, rect, gone: false, lines: loaded.lines, sections: new Map([[fnId, {loaded, callers}]]), open: new Map(), revealed: new Set()})
        rects.push(rect)
        const i = nodes.length - 1
        scene.add(i, loaded.file.split('/').slice(-2).join('/'))
        return i
    }

    function connect(l: Omit<Link, 'dy' | 'dyTo'>) {
        if (l.from === l.to) return
        if (links.some(x => x.from === l.from && x.to === l.to && x.line === l.line && x.path === l.path && x.toFn === l.toFn)) return
        links.push({...l, dy: 20, dyTo: 20})
    }

    function closeSection(i: number, fnId: string) {
        const n = nodes[i]!
        n.sections.delete(fnId)
        for (let k = links.length - 1; k >= 0; k--) {
            const l = links[k]!
            if ((l.to === i && l.toFn === fnId) || (l.from === i && !n.sections.size)) links.splice(k, 1)
        }
        if (!n.sections.size) {
            n.gone = true
            n.rect.x = -1e9; n.rect.y = -1e9; n.rect.w = 0; n.rect.h = 0
            for (let k = links.length - 1; k >= 0; k--) if (links[k]!.from === i || links[k]!.to === i) links.splice(k, 1)
            near.unmount(i)
            scene.remove(i)
        }
        refreshAll()
        relayout()
    }

    async function addCallers(i: number, fnId: string, tests: boolean) {
        const n = nodes[i]!, have = openFns(), s = n.sections.get(fnId)!
        let y = n.rect.y
        for (const c of s.callers.filter(c => c.isTest === tests && !have.has(c.from))) {
            const k = await open(c.from, n.lane - 1, y)
            connect({from: k, to: i, path: '', line: c.line, toFn: fnId})
            y = rects[k]!.y + rects[k]!.h
        }
        refreshAll()
        relayout()
    }

    layer.addEventListener('click', e => {
        const t = e.target as HTMLElement
        const cardEl = t.closest<HTMLElement>('#layer > .card')
        if (!cardEl) return
        const i = Number(cardEl.dataset.id), n = nodes[i]!
        const gap = t.closest<HTMLElement>('.gap')
        if (gap) { n.revealed.add(gap.dataset.gap!); near.refresh(i); return }
        const btn = t.closest<HTMLElement>('[data-callers],[data-tests],[data-close]')
        if (btn) {
            if (btn.dataset.close) closeSection(i, btn.dataset.close)
            else void addCallers(i, (btn.dataset.callers ?? btn.dataset.tests)!, !!btn.dataset.tests).catch(fail)
            return
        }
        const a = t.closest<HTMLElement>('a.call')
        if (!a) return
        const to = a.dataset.to!, path = a.dataset.path!, line = Number(a.dataset.line)
        if (e.ctrlKey || e.metaKey) {
            const z = cam.c.z, dy = (a.getBoundingClientRect().top - cardEl.getBoundingClientRect().top) / z
            void (async () => {
                const already = nodeOf(to)
                const k = already >= 0 && nodes[already]!.lane === n.lane + 1 ? already : await open(to, n.lane + 1, rects[i]!.y + dy - 20)
                connect({from: i, to: k, path, line, toFn: to})
                refreshAll()
                relayout()
                reveal(k)
            })().catch(fail)
            return
        }
        const key = nestKey(path, line, to)
        if (n.open.has(key)) {
            for (const k of [...n.open.keys()]) if (k === key || k.startsWith(key + '|')) n.open.delete(k)
            near.refresh(i)
            return
        }
        void data.fn(to).then(l => { n.open.set(key, l); near.refresh(i) }).catch(fail)
    })

    const cam = createCamera(host, req)
    function frame() {
        queued = false
        const {tx, ty, z} = cam.c
        layer.style.transform = `translate(${tx}px,${ty}px) scale(${z})`
        near.update(cam, cull)
        scene.draw(cam)
        if (near.more()) req()
        const ls = live()
        hud.innerHTML = `${esc(label(rootId))} · zoom ${z.toFixed(2)} · cards ${ls.length} · fns ${ls.reduce((a, n) => a + n.sections.size, 0)} · live ${near.live.size} · links ${links.length}`
    }
    await open(rootId, 0, 0)
    relayout()
    cam.set(40, 40, 1)
}

function fail(e: unknown) {
    hud.textContent = String(e)
    throw e
}

window.addEventListener('hashchange', () => location.reload())
start().catch(fail)
