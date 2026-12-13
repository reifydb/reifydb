// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {createCamera, type Rect} from './camera'
import {esc, fileCard, label, nestKey, type Nested} from './card'
import {createCull} from './cull'
import {createData, type Loaded} from './data'
import {laneXs, settle} from './layout'
import {createNear} from './near'
import {createScene, type Edge} from './scene'

type Caller = {from: string, line: number, isTest: boolean}
type Section = {loaded: Loaded, callers: Caller[]}
type Node = {file: string, lane: number, rect: Rect, goal: {x: number, y: number}, fresh: boolean, gone: boolean, want: number, sections: Map<string, Section>, open: Nested}
type Link = {from: number, to: number, opened: number, dy: number, dyTo: number, color: number, path: string, line: number, toFn: string}
const PALETTE = [0x7048e8, 0x1c7ed6, 0x0ca678, 0xd6336c, 0xae3ec9, 0x1098ad, 0x37b24d, 0x4263eb]
const TRAIL = 0xe8590c
const GLIDE = 200
type Step = {node: number, fn: string, parent: number}
type At = {node: number, fn: string}

const host = document.getElementById('host')!
const layer = document.getElementById('layer')!
const hud = document.getElementById('hud')!
const crumbs = document.getElementById('trail')!
const grip = document.getElementById('grip')!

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
    let anchor = 0
    let glide: {start: number, from: {x: number, y: number}[]} | null = null
    let lookBright = new Set<number>()
    let trailSet = new Set<Edge>()

    function record(node: number, fn: string, from?: At) {
        const at = steps.findIndex(x => x.node === node && x.fn === fn)
        if (at >= 0) cursor = at
        else {
            const parent = from ? steps.findIndex(x => x.node === from.node && x.fn === from.fn) : -1
            steps.push({node, fn, parent})
            cursor = steps.length - 1
        }
        focus = node
        restyle()
    }

    const origin = (i: number, el: HTMLElement): At =>
        ({node: i, fn: el.closest<HTMLElement>('.sec')?.dataset.fn ?? [...nodes[i]!.sections.keys()][0]!})

    function go(k: number) {
        const st = steps[k]
        if (!st) return
        cursor = k
        focus = st.node
        follow(st.node, st.fn)
        restyle()
    }

    function restyle() {
        const trail = new Map<Edge, number>()
        for (let k = 0; k < steps.length; k++) {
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

    const crumb = (k: number) =>
        `<span class="crumb${k === cursor ? ' at' : ''}" data-step="${k}"><b>${k}</b>${esc(label(steps[k]!.fn))}</span>`

    function drawMap() {
        const rows: string[] = []
        const walk = (p: number, d: number) => steps.forEach((x, k) => {
            if (x.parent !== p) return
            rows.push(`<div class="row" style="padding-left:${d * 16}px">${d ? '<span class="arr">&#9492;</span>' : ''}${crumb(k)}</div>`)
            walk(k, d + 1)
        })
        walk(-1, 0)
        crumbs.innerHTML = rows.join('')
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

    function move(to: (n: Node, i: number) => {x: number, y: number}) {
        const held = rects[anchor]!, {x, y} = held
        nodes.forEach((n, i) => {
            if (n.gone) return
            const at = to(n, i)
            n.rect.x = at.x; n.rect.y = at.y
            scene.changed(i)
        })
        if (held.x !== x || held.y !== y) cam.shift((x - held.x) * cam.c.z, (y - held.y) * cam.c.z)
        cull.build(rects)
        near.reposition()
    }

    function relayout() {
        const old = nodes.map(n => ({...n.goal}))
        settle(nodes, links)
        laneXs(nodes)
        if (nodes.some((n, i) => !n.gone && !n.fresh && (n.goal.x !== old[i]!.x || n.goal.y !== old[i]!.y)))
            glide = {start: performance.now(), from: rects.map(r => ({x: r.x, y: r.y}))}
        move((n, i) => {
            if (!n.fresh) return n.rect
            if (glide) glide.from[i] = {...n.goal}
            return n.goal
        })
        scene.setEdges(links)
        req()
    }

    function glideStep() {
        if (!glide) return
        const {start, from} = glide, t = Math.min(1, (performance.now() - start) / GLIDE), k = 1 - (1 - t) ** 3
        move((n, i) => t === 1 ? n.goal : {x: from[i]!.x + (n.goal.x - from[i]!.x) * k, y: from[i]!.y + (n.goal.y - from[i]!.y) * k})
        if (t === 1) glide = null
        else req()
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

    async function open(fnId: string, lane: number, y: number): Promise<number> {
        const [loaded, callers] = await Promise.all([data.fn(fnId), data.callers(fnId)])
        const have = nodes.findIndex(n => !n.gone && n.lane === lane && n.file === loaded.file)
        if (have >= 0) {
            nodes[have]!.sections.set(fnId, {loaded, callers})
            near.refresh(have)
            return have
        }
        const rect = {x: 0, y, w: 640, h: 70 + (loaded.fn[5] - loaded.fn[4] + 1) * 19}
        nodes.push({file: loaded.file, lane, rect, goal: {x: 0, y}, fresh: true, gone: false, want: y, sections: new Map([[fnId, {loaded, callers}]]), open: new Map()})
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
        const found: [number, number][] = []
        for (const c of s.callers.filter(c => c.isTest === tests && !have.has(c.from))) found.push([await open(c.from, n.lane - 1, n.rect.y), c.line])
        for (const [k, line] of found.reverse()) connect({from: k, to: i, opened: k, path: '', line, toFn: fnId})
        refreshAll()
        relayout()
    }

    layer.addEventListener('click', e => {
        const t = e.target as HTMLElement
        const cardEl = t.closest<HTMLElement>('#layer > .card')
        if (!cardEl) return
        const i = Number(cardEl.dataset.id), n = nodes[i]!
        anchor = i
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
                const k = await open(to, n.lane + 1, rects[i]!.y)
                connect({from: i, to: k, opened: k, path, line, toFn: to})
                refreshAll()
                relayout()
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
    grip.addEventListener('pointerdown', e => grip.setPointerCapture(e.pointerId))
    grip.addEventListener('pointermove', e => {
        if (!grip.hasPointerCapture(e.pointerId)) return
        document.body.style.setProperty('--side', Math.min(innerWidth * 0.7, Math.max(160, e.clientX)) + 'px')
    })
    crumbs.addEventListener('click', e => {
        const c = (e.target as HTMLElement).closest<HTMLElement>('[data-step]')
        if (c) go(Number(c.dataset.step))
    })
    window.addEventListener('keydown', e => {
        const t = e.target as HTMLElement
        if (t.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(t.tagName)) return
        if ((e.altKey && e.key === 'ArrowLeft') || (e.key === 'Backspace' && !e.altKey)) { e.preventDefault(); go(cursor - 1) }
        else if (e.altKey && e.key === 'ArrowRight') { e.preventDefault(); go(cursor + 1) }
        else if (e.key === 'Escape' && focus !== null) { focus = null; restyle() }
    })
    function frame() {
        queued = false
        glideStep()
        const place = () => { layer.style.transform = `translate(${cam.c.tx}px,${cam.c.ty}px) scale(${cam.c.z})` }
        place()
        near.update(cam, cull)
        place()
        if (!near.more()) for (const id of near.live.keys()) nodes[id]!.fresh = false
        for (const [id, el] of near.live) el.classList.toggle('dim', focus !== null && !lookBright.has(id))
        scene.draw(cam)
        if (near.more()) req()
        const ls = live()
        hud.innerHTML = `${esc(label(rootId))} · zoom ${cam.c.z.toFixed(2)} · cards ${ls.length} · fns ${ls.reduce((a, n) => a + n.sections.size, 0)} · live ${near.live.size} · links ${links.length}`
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
