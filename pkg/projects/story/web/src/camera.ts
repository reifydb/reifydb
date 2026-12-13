// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export type Rect = {x: number, y: number, w: number, h: number}
export type View = {tx: number, ty: number, z: number}

const MIN = 0.03, MAX = 2, SPEED = 900, FAST = 3, ZOOM = 1.6, GLIDE = 250, READ_Z = 1, MARGIN = 60

export function createCamera(host: HTMLElement, onChange: () => void) {
    const c: View = {tx: 40, ty: 40, z: 1}
    const set = (tx: number, ty: number, z: number) => {
        c.tx = tx; c.ty = ty; c.z = Math.max(MIN, Math.min(MAX, z))
        onChange()
    }
    const zoomAt = (sx: number, sy: number, z: number) => {
        const nz = Math.max(MIN, Math.min(MAX, z))
        set(sx - (sx - c.tx) * nz / c.z, sy - (sy - c.ty) * nz / c.z, nz)
    }
    host.addEventListener('wheel', e => {
        e.preventDefault()
        const r = host.getBoundingClientRect()
        zoomAt(e.clientX - r.left, e.clientY - r.top, c.z * Math.exp(-e.deltaY * 0.0025))
    }, {passive: false})
    const KEYS: Record<string, string> = {w: 'up', arrowup: 'up', s: 'down', arrowdown: 'down', a: 'left', arrowleft: 'left', d: 'right', arrowright: 'right', q: 'out', e: 'in'}
    const held = new Set<string>()
    let fast = false, last = 0, running = false
    const typing = (t: EventTarget | null) => t instanceof HTMLElement && (t.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(t.tagName))
    function step(now: number) {
        if (!held.size) { running = false; return }
        const dt = Math.min(0.05, (now - last) / 1000)
        last = now
        const v = SPEED * (fast ? FAST : 1) * dt
        const dx = (held.has('left') ? v : 0) - (held.has('right') ? v : 0)
        const dy = (held.has('up') ? v : 0) - (held.has('down') ? v : 0)
        const dz = held.has('in') ? Math.exp(ZOOM * dt) : held.has('out') ? Math.exp(-ZOOM * dt) : 1
        if (dz !== 1) zoomAt(host.clientWidth / 2, host.clientHeight / 2, c.z * dz)
        if (dx || dy) set(c.tx + dx, c.ty + dy, c.z)
        requestAnimationFrame(step)
    }
    window.addEventListener('keydown', e => {
        if (typing(e.target) || e.ctrlKey || e.metaKey || e.altKey) return
        fast = e.shiftKey
        const k = KEYS[e.key.toLowerCase()]
        if (!k) return
        e.preventDefault()
        held.add(k)
        if (!running) { running = true; last = performance.now(); requestAnimationFrame(step) }
    })
    window.addEventListener('keyup', e => {
        fast = e.shiftKey
        const k = KEYS[e.key.toLowerCase()]
        if (k) held.delete(k)
    })
    window.addEventListener('blur', () => held.clear())
    let drag: [number, number] | null = null
    host.addEventListener('pointerdown', e => {
        const t = e.target as HTMLElement
        if (e.button === 1 || (e.button === 0 && (t === host || t.tagName === 'CANVAS'))) {
            drag = [e.clientX, e.clientY]
            host.setPointerCapture(e.pointerId)
        }
    })
    host.addEventListener('pointermove', e => {
        if (!drag) return
        set(c.tx + e.clientX - drag[0], c.ty + e.clientY - drag[1], c.z)
        drag = [e.clientX, e.clientY]
    })
    host.addEventListener('pointerup', () => { drag = null })
    let tween = 0, sx = 0, sy = 0
    const shift = (dx: number, dy: number) => {
        sx += dx; sy += dy
        set(c.tx + dx, c.ty + dy, c.z)
    }
    function glide(tx: number, ty: number, z: number) {
        const from = {...c}, start = performance.now(), mine = ++tween, ox = sx, oy = sy
        const tick = (now: number) => {
            if (mine !== tween) return
            const t = Math.min(1, (now - start) / GLIDE), k = 1 - (1 - t) ** 3
            set(from.tx + (tx - from.tx) * k + sx - ox, from.ty + (ty - from.ty) * k + sy - oy, from.z + (z - from.z) * k)
            if (t < 1) requestAnimationFrame(tick)
        }
        requestAnimationFrame(tick)
    }
    function focus(r: {x: number, y: number, w: number}) {
        const W = host.clientWidth, z = READ_Z
        const left = r.w * z <= W - 2 * MARGIN ? (W - r.w * z) / 2 : MARGIN
        glide(left - r.x * z, MARGIN - r.y * z, z)
    }
    const stop = () => { tween++ }
    host.addEventListener('wheel', stop, {capture: true})
    host.addEventListener('pointerdown', stop, {capture: true})
    window.addEventListener('keydown', stop, {capture: true})
    const view = (): Rect => ({x: -c.tx / c.z, y: -c.ty / c.z, w: host.clientWidth / c.z, h: host.clientHeight / c.z})
    return {c, set, shift, zoomAt, view, focus}
}

export type Camera = ReturnType<typeof createCamera>
