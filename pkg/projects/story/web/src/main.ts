// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {createCamera, type Rect} from './camera'
import {esc, fileCard, label, nestKey, type Nested} from './card'
import {createCull} from './cull'
import {createData, type Loaded} from './data'
import {flowLane, laneXs} from './layout'
import {createNear} from './near'
import {createScene, type Edge} from './scene'

type Caller = {from: string, line: number, isTest: boolean}
type Section = {loaded: Loaded, callers: Caller[]}
type Node = {file: string, lane: number, rect: Rect, gone: boolean, sections: Map<string, Section>, open: Nested}
type Link = {from: number, to: number, dy: number, dyTo: number, color: number, path: string, line: number, toFn: string}
const PALETTE = [0x7048e8, 0x1c7ed6, 0x0ca678, 0xd6336c, 0xae3ec9, 0x1098ad, 0x37b24d, 0x4263eb]
const TRAIL = 0xe8590c
type Step = {node: number, fn: string, parent: number, t: number}
type At = {node: number, fn: string}
const MAP = new URLSearchParams(location.search).get('map') ?? 'b'

const host = document.getElementById('host')!
const layer = document.getElementById('layer')!
const hud = document.getElementById('hud')!
const crumbs = document.getElementById('trail')!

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

    const steps: Step[] = []
    let cursor = -1
    let focus: number | null = null
    let lookBright = new Set<number>()
    let trailSet = new Set<Edge>()

    let tick = 0
    function record(node: number, fn: string, from?: At) {
        const at = steps.findIndex(x => x.node === node && x.fn === fn)
        if (at >= 0) cursor = at
        else {
            const parent = from ? steps.findIndex(x => x.node === from.node && x.fn === from.fn) : -1
            steps.push({node, fn, parent, t: 0})
            cursor = steps.length - 1
        }
        steps[cursor]!.t = ++tick
        focus = node
        restyle()
    }

    const origin = (i: number, el: HTMLElement): At =>
        ({node: i, fn: el.closest<HTMLElement>('.sec')?.dataset.fn ?? [...nodes[i]!.sections.keys()][0]!})

    function pathTo(k: number): number[] {
        const out: number[] = []
        for (let j = k; j >= 0; j = steps[j]!.parent) out.unshift(j)
        return out
    }

    function back() {
        if (MAP === 'a') go(steps[cursor]?.parent ?? -1)
        else go(cursor - 1)
    }

    function forward() {
        if (MAP !== 'a') { go(cursor + 1); return }
        let best = -1
        steps.forEach((x, k) => { if (x.parent === cursor && (best < 0 || x.t > steps[best]!.t)) best = k })
        go(best)
    }

    function go(k: number) {
        const st = steps[k]
        if (!st) return
        cursor = k
        st.t = ++tick
        focus = st.node
        follow(st.node, st.fn)
        restyle()
    }

    function restyle() {
        const trail = new Map<Edge, number>()
        const numbered = MAP === 'a' ? pathTo(cursor) : steps.map((_, k) => k)
        for (const k of numbered) {
            const b = steps[k]!, a = steps[b.parent]
            if (!a) continue
            const l = links.find(x => x.from === a.node && x.to === b.node && x.toFn === b.fn)
            if (l) trail.set(l, k)
        }
        const bright = new Set<number>()
        if (focus !== null) {
            bright.add(focus)
            for (const l of links) {
                if (l.from === focus) bright.add(l.to)
                if (l.to === focus) bright.add(l.from)
            }
        }
        lookBright = bright
        trailSet = new Set(trail.keys())
        for (const [id, el] of near.live) paintRows(id, el)
        scene.setLook({trail, focus, bright})
        for (const [id, el] of near.live) el.classList.toggle('dim', focus !== null && !bright.has(id))
        drawMap()
        req()
    }

    const crumb = (k: number, extra = '') =>
        `<span class="crumb${k === cursor ? ' at' : ''}" data-step="${k}"${extra}><b>${k}</b>${esc(label(steps[k]!.fn))}</span>`

    function drawMap() {
        crumbs.className = 'map-' + MAP
        if (MAP === 'a') {
            const kids = steps.filter(x => x.parent === cursor).length
            crumbs.innerHTML = pathTo(cursor).map(k => crumb(k)).join('<span class="arr">&#8250;</span>') + (kids ? `<span class="arr">&#9656; ${kids}</span>` : '')
        } else if (MAP === 'b') {
            const rows: string[] = []
            const walk = (p: number, d: number) => steps.forEach((x, k) => {
                if (x.parent !== p) return
                rows.push(`<div class="row" style="padding-left:${d * 16}px">${d ? '<span class="arr">&#9492;</span>' : ''}${crumb(k)}</div>`)
                walk(k, d + 1)
            })
            walk(-1, 0)
            crumbs.innerHTML = rows.join('')
        } else crumbs.innerHTML = miniGraph()
    }

    function miniGraph(): string {
        const ids = nodes.map((_, i) => i).filter(i => !nodes[i]!.gone)
        if (!ids.length) return ''
        const x0 = Math.min(...ids.map(i => rects[i]!.x)), y0 = Math.min(...ids.map(i => rects[i]!.y))
        const x1 = Math.max(...ids.map(i => rects[i]!.x + rects[i]!.w)), y1 = Math.max(...ids.map(i => rects[i]!.y + rects[i]!.h))
        const W = 280, H = 200, k = Math.min(W / (x1 - x0), H / (y1 - y0))
        const X = (v: number) => (v - x0) * k, Y = (v: number) => (v - y0) * k
        const hex = (c: number) => '#' + c.toString(16).padStart(6, '0')
        const lines = links.filter(l => !nodes[l.from]!.gone && !nodes[l.to]!.gone).map(l => {
            const a = rects[l.from]!, b = rects[l.to]!
            const ax = X(a.x + a.w), ay = Y(a.y + l.dy), bx = X(b.x), by = Y(b.y + l.dyTo), m = (ax + bx) / 2
            const on = trailSet.has(l)
            return `<path d="M${ax},${ay} C${m},${ay} ${m},${by} ${bx},${by}" fill="none" stroke="${on ? hex(TRAIL) : hex(l.color)}" stroke-width="${on ? 2.5 : 1.2}"/>`
        }).join('')
        const boxes = ids.map(i => {
            const r = rects[i]!, at = steps[cursor]?.node === i
            const name = label([...nodes[i]!.sections.keys()][0]!).split('::').pop()!
            return `<g data-node="${i}" style="cursor:pointer"><rect x="${X(r.x)}" y="${Y(r.y)}" width="${Math.max(2, r.w * k)}" height="${Math.max(2, r.h * k)}" rx="2" fill="${at ? '#fff4e6' : '#fff'}" stroke="${at ? hex(TRAIL) : '#adb5bd'}"/><text x="${X(r.x) + 3}" y="${Y(r.y) + 9}" font-size="8">${esc(name)}</text></g>`
        }).join('')
        return `<svg width="${W}" height="${H}">${lines}${boxes}</svg>`
    }

    function prune() {
        const keep = (st: Step) => !nodes[st.node]!.gone && nodes[st.node]!.sections.has(st.fn)
        const map = new Map<number, number>()
        const rest: Step[] = []
        steps.forEach((x, k) => { if (keep(x)) { map.set(k, rest.length); rest.push(x) } })
        for (const x of rest) {
            let p = x.parent
            while (p >= 0 && !map.has(p)) p = steps[p]!.parent
            x.parent = p >= 0 ? map.get(p)! : -1
        }
        let c = cursor
        while (c >= 0 && !map.has(c)) c = steps[c]!.parent
        steps.splice(0, steps.length, ...rest)
        cursor = c >= 0 ? map.get(c)! : Math.min(0, steps.length - 1)
        if (focus !== null && nodes[focus]!.gone) focus = null
    }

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
        return fileCard({file: n.file, sections: [...n.sections.values()].map(s => s.loaded), open: n.open, controls: id => controls(i, id)})
    }

    const linkEl = (el: HTMLElement, l: Link) =>
        el.querySelector<HTMLElement>(`a.call[data-path="${CSS.escape(l.path)}"][data-line="${l.line}"][data-to="${CSS.escape(l.toFn)}"]`)

    function paintRows(i: number, el: HTMLElement) {
        for (const r of el.querySelectorAll<HTMLElement>('.cl.linked')) { r.classList.remove('linked'); r.style.removeProperty('--lc') }
        for (const l of links) {
            if (l.from !== i) continue
            const row = linkEl(el, l)?.closest<HTMLElement>('.cl')
            if (!row) continue
            row.classList.add('linked')
            row.style.setProperty('--lc', '#' + (trailSet.has(l) ? TRAIL : l.color).toString(16).padStart(6, '0'))
        }
    }

    function measure(i: number, el: HTMLElement) {
        paintRows(i, el)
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
        if (MAP === 'c') drawMap()
        nodes.forEach((n, i) => { if (!n.gone) scene.changed(i) })
        scene.setEdges(links)
        req()
    }

    const refreshAll = () => nodes.forEach((n, i) => { if (!n.gone) near.refresh(i) })

    function focusSection(i: number, fnId: string) {
        const el = near.live.get(i), r = rects[i]!
        const sec = el?.querySelector<HTMLElement>(`.sec[data-fn="${CSS.escape(fnId)}"]`)
        const dy = el && sec ? (sec.getBoundingClientRect().top - el.getBoundingClientRect().top) / cam.c.z : 0
        cam.focus({x: r.x, y: r.y + dy, w: r.w})
    }

    function follow(i: number, fnId: string) {
        if (near.live.has(i)) { focusSection(i, fnId); return }
        cam.focus(rects[i]!)
        setTimeout(() => focusSection(i, fnId), 300)
    }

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
        nodes.push({file: loaded.file, lane, rect, gone: false, sections: new Map([[fnId, {loaded, callers}]]), open: new Map()})
        rects.push(rect)
        const i = nodes.length - 1
        scene.add(i, loaded.file.split('/').slice(-2).join('/'))
        return i
    }

    let hue = 0
    function connect(l: Omit<Link, 'dy' | 'dyTo' | 'color'>) {
        if (l.from === l.to) return
        if (links.some(x => x.from === l.from && x.to === l.to && x.line === l.line && x.path === l.path && x.toFn === l.toFn)) return
        links.push({...l, dy: 20, dyTo: 20, color: PALETTE[hue++ % PALETTE.length]!})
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
        prune()
        refreshAll()
        relayout()
        restyle()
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
        const jump = t.closest<HTMLElement>('[data-jump]')
        if (jump) { focusSection(i, jump.dataset.jump!); record(i, jump.dataset.jump!, origin(i, jump)); return }
        const btn = t.closest<HTMLElement>('[data-callers],[data-tests],[data-close]')
        if (btn) {
            if (btn.dataset.close) closeSection(i, btn.dataset.close)
            else void addCallers(i, (btn.dataset.callers ?? btn.dataset.tests)!, !!btn.dataset.tests).catch(fail)
            return
        }
        const a = t.closest<HTMLElement>('a.call')
        if (!a) {
            if (focus !== i) { focus = i; restyle() }
            return
        }
        const to = a.dataset.to!, path = a.dataset.path!, line = Number(a.dataset.line)
        if ((e.ctrlKey || e.metaKey) && !a.closest('.nest')) {
            const there = nodeOf(to)
            if (there >= 0) { follow(there, to); record(there, to, origin(i, a)); return }
            const from = origin(i, a)
            const z = cam.c.z, dy = (a.getBoundingClientRect().top - cardEl.getBoundingClientRect().top) / z
            void (async () => {
                const target = await data.fn(to)
                if (target.file === n.file) {
                    await open(to, n.lane, rects[i]!.y)
                    refreshAll()
                    relayout()
                    requestAnimationFrame(() => focusSection(i, to))
                    record(i, to, from)
                    return
                }
                const k = await open(to, n.lane + 1, rects[i]!.y + dy - 20)
                connect({from: i, to: k, path, line, toFn: to})
                refreshAll()
                relayout()
                reveal(k)
                record(k, to, from)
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
    let hover: HTMLElement[] = []
    const clearHover = () => { for (const h of hover) h.remove(); hover = [] }
    layer.addEventListener('mouseover', e => {
        const a = (e.target as HTMLElement).closest<HTMLElement>('a.call[data-s]')
        clearHover()
        if (!a) return
        const tx = a.closest<HTMLElement>('.tx'), cardEl = a.closest<HTMLElement>('#layer > .card')
        if (!tx || !cardEl) return
        const range = textRange(tx, Number(a.dataset.s), Number(a.dataset.e))
        if (!range) return
        const box = cardEl.getBoundingClientRect(), z = cam.c.z
        for (const r of [range.getBoundingClientRect()]) {
            const d = document.createElement('div')
            d.className = 'span-hl'
            Object.assign(d.style, {left: `${(r.left - box.left) / z}px`, top: `${(r.top - box.top) / z}px`, width: `${r.width / z}px`, height: `${r.height / z}px`})
            cardEl.appendChild(d)
            hover.push(d)
        }
    })
    layer.addEventListener('mouseleave', clearHover)
    host.addEventListener('dblclick', e => {
        const t = e.target as HTMLElement
        window.getSelection()?.removeAllRanges()
        const cardEl = t.closest<HTMLElement>('#layer > .card')
        if (cardEl) {
            const r = rects[Number(cardEl.dataset.id)]!
            const sec = t.closest<HTMLElement>('.sec')
            const dy = sec ? (sec.getBoundingClientRect().top - cardEl.getBoundingClientRect().top) / cam.c.z : 0
            cam.focus({x: r.x, y: r.y + dy, w: r.w})
            const i = Number(cardEl.dataset.id)
            record(i, sec?.dataset.fn ?? [...nodes[i]!.sections.keys()][0]!)
            return
        }
        const box = host.getBoundingClientRect(), z = cam.c.z
        const wx = (e.clientX - box.left - cam.c.tx) / z, wy = (e.clientY - box.top - cam.c.ty) / z
        const hit = [...cull.query({x: wx, y: wy, w: 1, h: 1}, rects)].filter(i => !nodes[i]!.gone)
        const i = hit[hit.length - 1]
        if (i !== undefined) {
            cam.focus(rects[i]!)
            record(i, [...nodes[i]!.sections.values()].sort((a, b) => a.loaded.fn[4] - b.loaded.fn[4])[0]!.loaded.fn[0])
        }
    })
    new ResizeObserver(req).observe(host)
    if (MAP === 'b') {
        document.body.classList.add('side')
        const grip = document.body.appendChild(document.createElement('div'))
        grip.id = 'grip'
        grip.addEventListener('pointerdown', e => grip.setPointerCapture(e.pointerId))
        grip.addEventListener('pointermove', e => {
            if (!grip.hasPointerCapture(e.pointerId)) return
            document.body.style.setProperty('--side', Math.min(innerWidth * 0.7, Math.max(160, e.clientX)) + 'px')
            req()
        })
    }
    crumbs.addEventListener('click', e => {
        const c = (e.target as HTMLElement).closest<HTMLElement>('[data-step]')
        if (c) { go(Number(c.dataset.step)); return }
        const g = (e.target as Element).closest<SVGElement>('[data-node]')
        if (g) { const i = Number(g.dataset.node); focus = i; cam.focus(rects[i]!); restyle() }
    })
    window.addEventListener('keydown', e => {
        const t = e.target as HTMLElement
        if (t.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(t.tagName)) return
        if ((e.altKey && e.key === 'ArrowLeft') || (e.key === 'Backspace' && !e.altKey)) { e.preventDefault(); back() }
        else if (e.altKey && e.key === 'ArrowRight') { e.preventDefault(); forward() }
        else if (e.key === 'Escape' && focus !== null) { focus = null; restyle() }
    })
    function frame() {
        queued = false
        const {tx, ty, z} = cam.c
        layer.style.transform = `translate(${tx}px,${ty}px) scale(${z})`
        near.update(cam, cull)
        for (const [id, el] of near.live) el.classList.toggle('dim', focus !== null && !lookBright.has(id))
        scene.draw(cam)
        if (near.more()) req()
        const ls = live()
        hud.innerHTML = `${esc(label(rootId))} · zoom ${z.toFixed(2)} · cards ${ls.length} · fns ${ls.reduce((a, n) => a + n.sections.size, 0)} · live ${near.live.size} · links ${links.length}`
    }
    await open(rootId, 0, 0)
    relayout()
    record(0, rootId)
    cam.set(40, 40, 1)
}

function textRange(el: HTMLElement, from: number, to: number): Range | null {
    const walk = document.createTreeWalker(el, NodeFilter.SHOW_TEXT)
    const range = document.createRange()
    let at = 0, started = false
    for (let n = walk.nextNode(); n; n = walk.nextNode()) {
        const len = n.textContent?.length ?? 0
        if (!started && from <= at + len) { range.setStart(n, from - at); started = true }
        if (started && to <= at + len) { range.setEnd(n, to - at); return range }
        at += len
    }
    return null
}

function fail(e: unknown) {
    hud.textContent = String(e)
    throw e
}

window.addEventListener('hashchange', () => location.reload())
start().catch(fail)
