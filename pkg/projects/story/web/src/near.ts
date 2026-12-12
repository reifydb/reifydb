// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type {Camera, Rect} from './camera'
import type {Cull} from './cull'

const READ = 0.45, BUDGET = 6, MOUNT = 300, KEEP = 900

export function createNear(layer: HTMLElement, rects: Rect[], render: (id: number) => string, onMeasure: (id: number, el: HTMLElement) => void) {
    const live = new Map<number, HTMLElement>()
    let pending = false
    const place = (el: HTMLElement, id: number) => {
        const r = rects[id]!
        el.style.transform = `translate(${r.x}px,${r.y}px)`
    }
    function fill(el: HTMLElement, id: number) {
        el.innerHTML = render(id)
        onMeasure(id, el)
    }
    function mount(id: number) {
        const el = document.createElement('div')
        el.className = 'card'
        el.dataset.id = String(id)
        place(el, id)
        layer.appendChild(el)
        live.set(id, el)
        fill(el, id)
    }
    function unmount(id: number) {
        live.get(id)?.remove()
        live.delete(id)
    }
    function update(cam: Camera, cull: Cull) {
        pending = false
        if (cam.c.z < READ) {
            for (const id of [...live.keys()]) unmount(id)
            return
        }
        const v = cam.view(), m = MOUNT / cam.c.z, k = KEEP / cam.c.z
        const want = cull.query({x: v.x - m, y: v.y - m, w: v.w + 2 * m, h: v.h + 2 * m}, rects)
        const keep = cull.query({x: v.x - k, y: v.y - k, w: v.w + 2 * k, h: v.h + 2 * k}, rects)
        for (const id of [...live.keys()]) if (!keep.has(id)) unmount(id)
        const cx = v.x + v.w / 2, cy = v.y + v.h / 2
        const d = (id: number) => { const r = rects[id]!; return (r.x + r.w / 2 - cx) ** 2 + (r.y + r.h / 2 - cy) ** 2 }
        const todo = [...want].filter(id => !live.has(id)).sort((a, b) => d(a) - d(b))
        todo.slice(0, BUDGET).forEach(mount)
        pending = todo.length > BUDGET
    }
    const refresh = (id: number) => { const el = live.get(id); if (el) fill(el, id) }
    const reposition = () => { for (const [id, el] of live) place(el, id) }
    return {live, update, refresh, unmount, reposition, more: () => pending}
}
