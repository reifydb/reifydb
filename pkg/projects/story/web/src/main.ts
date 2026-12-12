// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {createCamera, type Rect} from './camera'
import {card, esc, label, nestKey, type Nested} from './card'
import {createCull} from './cull'
import {createData, type Loaded} from './data'
import {flowLane, laneXs} from './layout'
import {createNear} from './near'
import {createScene} from './scene'

type Caller = {from: string, line: number, isTest: boolean}
type Node = {fnId: string, lane: number, rect: Rect, gone: boolean, loaded: Loaded, callers: Caller[], open: Nested}
type Link = {from: number, to: number, dy: number, path: string, line: number, toFn: string}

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

    const openIds = () => new Set(nodes.filter(n => !n.gone).map(n => n.fnId))

    function controls(i: number): string {
        const n = nodes[i]!, open = openIds()
        const prod = n.callers.filter(c => !c.isTest && !open.has(c.from)).length
        const tests = n.callers.filter(c => c.isTest && !open.has(c.from)).length
        let h = ''
        if (prod) h += `<span class="btn" data-callers="${i}">&#8676; callers ${prod}</span>`
        if (tests) h += `<span class="btn" data-tests="${i}">+ ${tests} tests</span>`
        if (i !== 0) h += `<span class="x" data-close="${i}">&#10005;</span>`
        return h
    }

    const render = (i: number) => {
        const n = nodes[i]!
        return card(n.loaded, {path: '', open: n.open, stack: [], controls: controls(i)})
    }

    function linkEl(el: HTMLElement, l: Link): HTMLElement | null {
        return el.querySelector(`a.call[data-path="${CSS.escape(l.path)}"][data-line="${l.line}"][data-to="${CSS.escape(l.toFn)}"]`)
    }

    function measure(i: number, el: HTMLElement) {
        const r = rects[i]!, z = cam.c.z, box = el.getBoundingClientRect()
        let moved = Math.abs(r.w - el.offsetWidth) >= 1 || Math.abs(r.h - el.offsetHeight) >= 1
        r.w = el.offsetWidth; r.h = el.offsetHeight
        for (const l of links) {
            if (l.from !== i) continue
            const a = linkEl(el, l)
            const dy = a ? (a.getBoundingClientRect().top - box.top) / z + a.offsetHeight / 2 : 20
            if (Math.abs(dy - l.dy) >= 1) { l.dy = dy; scene.changed(l.to); moved = true }
        }
        if (moved) relayout()
    }

    const near = createNear(layer, rects, render, measure)

    function relayout() {
        const lanes = new Set(nodes.filter(n => !n.gone).map(n => n.lane))
        for (const l of lanes) flowLane(nodes, l)
        laneXs(nodes)
        cull.build(rects)
        near.reposition()
        nodes.forEach((n, i) => { if (!n.gone) scene.changed(i) })
        scene.setEdges(links)
        req()
    }

    function reveal(i: number) {
        const r = rects[i]!, v = cam.view()
        if (r.x >= v.x && r.x + Math.min(r.w, v.w) <= v.x + v.w && r.y >= v.y && r.y + 40 <= v.y + v.h) return
        cam.set(host.clientWidth / 2 - (r.x + Math.min(r.w, 700) / 2) * cam.c.z, 60 - r.y * cam.c.z, cam.c.z)
    }

    async function open(fnId: string, lane: number, y: number): Promise<number> {
        const have = nodes.findIndex(n => !n.gone && n.fnId === fnId)
        if (have >= 0) return have
        const [loaded, callers] = await Promise.all([data.fn(fnId), data.callers(fnId)])
        const rect = {x: 0, y, w: 640, h: 48 + (loaded.fn[5] - loaded.fn[4] + 1) * 19}
        nodes.push({fnId, lane, rect, gone: false, loaded, callers, open: new Map()})
        rects.push(rect)
        const i = nodes.length - 1
        scene.add(i, label(fnId))
        return i
    }

    function connect(l: Omit<Link, 'dy'>) {
        if (links.some(x => x.from === l.from && x.to === l.to && x.line === l.line && x.path === l.path)) return
        links.push({...l, dy: 20})
    }

    function close(i: number) {
        const n = nodes[i]!
        n.gone = true
        n.rect.x = -1e9; n.rect.y = -1e9; n.rect.w = 0; n.rect.h = 0
        for (let k = links.length - 1; k >= 0; k--) if (links[k]!.from === i || links[k]!.to === i) links.splice(k, 1)
        near.unmount(i)
        scene.remove(i)
        nodes.forEach((m, k) => { if (!m.gone) near.refresh(k) })
        relayout()
    }

    async function addCallers(i: number, tests: boolean) {
        const n = nodes[i]!, have = openIds()
        let y = n.rect.y
        for (const c of n.callers.filter(c => c.isTest === tests && !have.has(c.from))) {
            const k = await open(c.from, n.lane - 1, y)
            connect({from: k, to: i, path: '', line: c.line, toFn: n.fnId})
            y = rects[k]!.y + rects[k]!.h
        }
        near.refresh(i)
        relayout()
    }

    layer.addEventListener('click', e => {
        const t = e.target as HTMLElement
        const cardEl = t.closest<HTMLElement>('.card')
        if (!cardEl) return
        const i = Number(cardEl.dataset.id)
        const btn = t.closest<HTMLElement>('[data-callers],[data-tests],[data-close]')
        if (btn) {
            if (btn.dataset.close) close(i)
            else void addCallers(i, !!btn.dataset.tests).catch(fail)
            return
        }
        const a = t.closest<HTMLElement>('a.call')
        if (!a) return
        const to = a.dataset.to!, path = a.dataset.path!, line = Number(a.dataset.line)
        if (e.ctrlKey || e.metaKey) {
            const z = cam.c.z, dy = (a.getBoundingClientRect().top - cardEl.getBoundingClientRect().top) / z
            void (async () => {
                const k = await open(to, nodes[i]!.lane + 1, rects[i]!.y + dy - 20)
                connect({from: i, to: k, path, line, toFn: to})
                nodes.forEach((m, j) => { if (!m.gone && j !== k) near.refresh(j) })
                relayout()
                reveal(k)
            })().catch(fail)
            return
        }
        const key = nestKey(path, line, to), n = nodes[i]!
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
        hud.innerHTML = `${esc(rootId)} · zoom ${z.toFixed(2)} · cards ${nodes.filter(n => !n.gone).length} · live ${near.live.size} · links ${links.length}`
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
