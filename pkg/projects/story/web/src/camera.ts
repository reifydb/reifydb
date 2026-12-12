// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export type Rect = {x: number, y: number, w: number, h: number}
export type View = {tx: number, ty: number, z: number}

const MIN = 0.03, MAX = 2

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
        if (e.ctrlKey || e.metaKey) zoomAt(e.clientX - r.left, e.clientY - r.top, c.z * Math.exp(-e.deltaY * 0.0025))
        else set(c.tx - e.deltaX, c.ty - e.deltaY, c.z)
    }, {passive: false})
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
    const view = (): Rect => ({x: -c.tx / c.z, y: -c.ty / c.z, w: host.clientWidth / c.z, h: host.clientHeight / c.z})
    return {c, set, zoomAt, view}
}

export type Camera = ReturnType<typeof createCamera>
