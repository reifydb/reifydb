// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {Application, BitmapFont, BitmapText, Container, Graphics} from 'pixi.js'
import type {Camera, Rect} from './camera'

type Card = {c: Container, box: Graphics, name: BitmapText, w: number, h: number}
export type Edge = {from: number, to: number, dy: number, dyTo: number}

export async function createScene(host: HTMLElement, rects: Rect[]) {
    const app = new Application()
    await app.init({resizeTo: host, background: '#fafaf8', antialias: true, resolution: devicePixelRatio, autoDensity: true, autoStart: false, preference: 'webgl'})
    app.ticker.stop()
    Object.assign(app.canvas.style, {position: 'absolute', left: '0', top: '0'})
    host.prepend(app.canvas)
    BitmapFont.install({name: 'story-name', style: {fontFamily: 'monospace', fontSize: 30, fontWeight: 'bold', fill: '#1d1d1b'}, chars: [[' ', '~']], resolution: 2})
    const world = new Container(), edgeLayer = new Container(), cardLayer = new Container()
    world.addChild(edgeLayer, cardLayer)
    app.stage.addChild(world)
    const cards = new Map<number, Card>()
    const lines = new Map<Edge, Graphics>()

    function add(id: number, text: string) {
        const c = new Container(), box = new Graphics()
        const name = new BitmapText({text, style: {fontFamily: 'story-name', fontSize: 15}})
        name.position.set(12, 8)
        c.addChild(box, name)
        cardLayer.addChild(c)
        cards.set(id, {c, box, name, w: -1, h: -1})
    }
    function remove(id: number) {
        const k = cards.get(id)
        if (!k) return
        k.c.destroy({children: true})
        cards.delete(id)
    }
    function placeCard(id: number) {
        const r = rects[id]!, k = cards.get(id)
        if (!k) return
        k.c.position.set(r.x, r.y)
        if (k.w !== r.w || k.h !== r.h) {
            k.box.clear().roundRect(0, 0, r.w, r.h, 10).fill({color: 0xffffff}).stroke({width: 1, color: 0xcfcdc4})
            k.w = r.w; k.h = r.h
        }
    }
    function drawEdge(e: Edge, g: Graphics) {
        const a = rects[e.from]!, b = rects[e.to]!
        const x1 = a.x + a.w, y1 = a.y + e.dy, x2 = b.x, y2 = b.y + e.dyTo
        const dx = Math.max(60, Math.abs(x2 - x1) / 2)
        g.clear().moveTo(x1, y1).bezierCurveTo(x1 + dx, y1, x2 - dx, y2, x2, y2).stroke({width: 1.5, color: 0x7048e8, alpha: 0.6})
    }
    function setEdges(edges: Edge[]) {
        const keep = new Set(edges)
        for (const [e, g] of lines) if (!keep.has(e)) { g.destroy(); lines.delete(e) }
        for (const e of edges) if (!lines.has(e)) { const g = new Graphics(); edgeLayer.addChild(g); lines.set(e, g) }
    }
    const dirty = new Set<number>()
    function draw(cam: Camera) {
        for (const id of dirty) placeCard(id)
        if (dirty.size) for (const [e, g] of lines) if (dirty.has(e.from) || dirty.has(e.to)) drawEdge(e, g)
        dirty.clear()
        world.position.set(cam.c.tx, cam.c.ty)
        world.scale.set(cam.c.z)
        const show = cam.c.z > 0.12
        for (const k of cards.values()) k.name.visible = show
        app.render()
    }
    return {add, remove, setEdges, draw, changed: (id: number) => dirty.add(id)}
}
