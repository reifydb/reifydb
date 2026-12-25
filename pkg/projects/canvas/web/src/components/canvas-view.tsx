// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { type Dispatch, type SetStateAction, useCallback, useEffect, useMemo, useRef, useState, type PointerEvent, type WheelEvent } from 'react'
import { resolveColor, useTheme } from '@reifydb/ui'
import { FRAME, FRAME_COLOR, FRAME_EDGE } from '@/frame'
import { CANVAS_SIZE, TILE_SIZE, type TileKey, inCanvas, parseTileKey, tilesInRect } from '@/geometry'
import type { Activity, Streak } from '@/activity'
import { MINIMAP_SIZE, type Minimap } from '@/minimap'
import { PALETTE, cssColor } from '@/palette'
import type { Pending } from '@/pending'
import type { Pixel } from '@/pack'
import type { PixelBuffer, Tile } from '@/pixels'
import { SHAPES, type Point, type ShapeTool, type Tool, isShape, linePixels } from '@/tools'
import { GoldPlate } from './gold-plate'
import { Pings, tileCenter } from './pings'
import { isTyping } from './toolbar'

export const MIN_ZOOM = 0.5
export const MAX_ZOOM = 32

const ZOOM_STEP = 1.25
const OVERVIEW_ZOOM = 0.25
const MIP_LEVELS = 4
const EDGE_MARGIN = 64

export interface View {
  zoom: number
  x: number
  y: number
}

interface CanvasViewProps {
  buffer: PixelBuffer
  minimap: Minimap
  camera: Camera
  activity: Activity
  pending: Pending
  tool: Tool
  color: number
  onStroke: (points: Point[]) => void
  onShape: (points: Point[]) => void
  onPick: (point: Point) => void
  onHover: (pixel: Point | null) => void
  ghost: Pixel[] | null
  highlight: Streak | null
  layerVisible: boolean
  onCanvas: (point: Point) => void
}

type Gesture =
  | { kind: 'pan'; startX: number; startY: number; view: View }
  | { kind: 'stroke'; last: Point }
  | { kind: 'shape'; shape: ShapeTool; start: Point }

export interface Camera {
  view: View
  setView: Dispatch<SetStateAction<View>>
  size: { width: number; height: number }
  setSize: (size: { width: number; height: number }) => void
  zoomAt: (zoom: number, cx: number, cy: number) => void
  zoomIn: () => void
  zoomOut: () => void
  reset: () => void
  centerOn: (point: Point) => void
}

export function useCamera(): Camera {
  const [size, setSize] = useState({ width: 0, height: 0 })
  const [view, setView] = useState<View>({ zoom: 1, x: 0, y: 0 })

  useEffect(() => {
    setView((current) => clampView(current, size))
  }, [size])

  const zoomAt = useCallback(
    (zoom: number, cx: number, cy: number) => {
      setView((current) => {
        const fit = (Math.min(size.width, size.height) - 2 * FRAME) / CANVAS_SIZE
        const next = Math.min(MAX_ZOOM, Math.max(Math.min(MIN_ZOOM, fit), zoom))
        const scale = next / current.zoom
        return clampView({ zoom: next, x: cx - (cx - current.x) * scale, y: cy - (cy - current.y) * scale }, size)
      })
    },
    [size],
  )

  const zoomIn = useCallback(() => zoomAt(view.zoom * ZOOM_STEP, size.width / 2, size.height / 2), [zoomAt, view.zoom, size])
  const zoomOut = useCallback(() => zoomAt(view.zoom / ZOOM_STEP, size.width / 2, size.height / 2), [zoomAt, view.zoom, size])
  const reset = useCallback(() => zoomAt(1, size.width / 2, size.height / 2), [zoomAt, size])
  const centerOn = useCallback(
    (point: Point) =>
      setView((current) =>
        clampView({ zoom: current.zoom, x: size.width / 2 - point.x * current.zoom, y: size.height / 2 - point.y * current.zoom }, size),
      ),
    [size],
  )

  return { view, setView, size, setSize, zoomAt, zoomIn, zoomOut, reset, centerOn }
}

export function CanvasView({ buffer, minimap, camera, activity, pending, layerVisible, tool, color, ghost, highlight, onStroke, onShape, onPick, onCanvas, onHover }: CanvasViewProps) {
  const containerRef = useRef<HTMLDivElement>(null)
  const canvasRef = useRef<HTMLCanvasElement>(null)
  const bitmapsRef = useRef(new Map<TileKey, HTMLCanvasElement[]>())
  const overviewRef = useRef<{ canvas: HTMLCanvasElement; stale: boolean } | null>(null)
  const compositeRef = useRef<HTMLCanvasElement | null>(null)
  const gestureRef = useRef<Gesture | null>(null)
  const { view, setView, size, setSize, zoomAt, zoomIn, zoomOut, reset } = camera
  const [space, setSpace] = useState(false)
  const [panning, setPanning] = useState(false)
  const [preview, setPreview] = useState<Point[] | null>(null)
  const { resolved } = useTheme()
  const outside = useMemo(() => resolveColor('--color-bg-elevated', document.documentElement), [resolved])

  useEffect(() => {
    const container = containerRef.current
    if (!container) return
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect
      setSize({ width, height })
    })
    observer.observe(container)
    return () => observer.disconnect()
  }, [])

  useEffect(() => {
    const canvas = canvasRef.current
    const context = canvas?.getContext('2d')
    if (!canvas || !context) return
    let frame = 0
    const flush = () => {
      frame = 0
      const bitmaps = bitmapsRef.current
      for (const key of buffer.takeDirty()) bitmaps.delete(key)
      if (canvas.width !== size.width || canvas.height !== size.height) {
        canvas.width = size.width
        canvas.height = size.height
      }
      context.clearRect(0, 0, canvas.width, canvas.height)
      context.imageSmoothingEnabled = false
      const canvasSpan = CANVAS_SIZE * view.zoom
      context.fillStyle = outside
      context.fillRect(0, 0, canvas.width, canvas.height)
      context.fillStyle = FRAME_COLOR
      context.fillRect(view.x - FRAME, view.y - FRAME, canvasSpan + 2 * FRAME, canvasSpan + 2 * FRAME)
      context.clearRect(view.x, view.y, canvasSpan, canvasSpan)
      if (view.zoom < OVERVIEW_ZOOM) {
        bitmaps.clear()
        context.drawImage(overview(minimap, overviewRef), view.x, view.y, canvasSpan, canvasSpan)
      } else {
        const span = TILE_SIZE * view.zoom
        const level = view.zoom >= 1 ? 0 : Math.min(MIP_LEVELS, Math.ceil(Math.log2(1 / view.zoom)))
        const visible = tilesInRect(
          -view.x / view.zoom,
          -view.y / view.zoom,
          (size.width - view.x) / view.zoom,
          (size.height - view.y) / view.zoom,
        )
        for (const key of bitmaps.keys()) if (!visible.has(key)) bitmaps.delete(key)
        const chains: [number, number, HTMLCanvasElement[]][] = []
        for (const key of visible) {
          let chain = bitmaps.get(key)
          if (!chain) {
            const tile = buffer.tile(key)
            if (!tile) continue
            chain = [tileBitmap(tile)]
            bitmaps.set(key, chain)
          }
          const [tx, ty] = parseTileKey(key)
          chains.push([tx, ty, chain])
        }
        if (level === 0) {
          for (const [tx, ty, chain] of chains) {
            const left = Math.round(view.x + tx * span)
            const top = Math.round(view.y + ty * span)
            context.drawImage(chain[0], left, top, Math.round(view.x + (tx + 1) * span) - left, Math.round(view.y + (ty + 1) * span) - top)
          }
        } else if (chains.length > 0) {
          const cell = TILE_SIZE >> level
          const tx0 = Math.min(...chains.map(([tx]) => tx))
          const ty0 = Math.min(...chains.map(([, ty]) => ty))
          const columns = Math.max(...chains.map(([tx]) => tx)) - tx0 + 1
          const rows = Math.max(...chains.map(([, ty]) => ty)) - ty0 + 1
          const composite = compositeRef.current ?? (compositeRef.current = document.createElement('canvas'))
          composite.width = columns * cell
          composite.height = rows * cell
          const compositeContext = composite.getContext('2d')
          if (!compositeContext) throw new Error('2d canvas context unavailable')
          compositeContext.imageSmoothingEnabled = false
          for (const [tx, ty, chain] of chains) compositeContext.drawImage(mip(chain, level), (tx - tx0) * cell, (ty - ty0) * cell)
          context.imageSmoothingEnabled = true
          context.imageSmoothingQuality = 'high'
          context.drawImage(composite, view.x + tx0 * span, view.y + ty0 * span, columns * span, rows * span)
          context.imageSmoothingEnabled = false
        }
      }
      const cell = Math.ceil(view.zoom)
      if (layerVisible) {
        context.globalAlpha = 0.85
        for (const pixel of pending.entries()) {
          context.fillStyle = cssColor(pixel.color)
          context.fillRect(Math.floor(view.x + pixel.x * view.zoom), Math.floor(view.y + pixel.y * view.zoom), cell, cell)
        }
        context.globalAlpha = 1
      }
      if (preview) {
        context.fillStyle = cssColor(color)
        for (const point of preview) {
          if (!inCanvas(point.x, point.y)) continue
          context.fillRect(Math.floor(view.x + point.x * view.zoom), Math.floor(view.y + point.y * view.zoom), cell, cell)
        }
      }
      if (ghost) {
        context.globalAlpha = 0.5
        for (const pixel of ghost) {
          if (!inCanvas(pixel.x, pixel.y)) continue
          context.fillStyle = cssColor(pixel.color)
          context.fillRect(Math.floor(view.x + pixel.x * view.zoom), Math.floor(view.y + pixel.y * view.zoom), cell, cell)
        }
        context.globalAlpha = 1
      }
      context.strokeStyle = FRAME_EDGE
      context.lineWidth = 2
      context.strokeRect(view.x - 1, view.y - 1, canvasSpan + 2, canvasSpan + 2)
    }
    const schedule = () => {
      if (frame === 0) frame = requestAnimationFrame(flush)
    }
    schedule()
    const unsubscribeBuffer = buffer.subscribe(schedule)
    const unsubscribePending = pending.subscribe(schedule)
    const unsubscribeMinimap = minimap.subscribe(() => {
      if (overviewRef.current) overviewRef.current.stale = true
      if (view.zoom < OVERVIEW_ZOOM) schedule()
    })
    return () => {
      unsubscribeBuffer()
      unsubscribePending()
      unsubscribeMinimap()
      if (frame !== 0) cancelAnimationFrame(frame)
    }
  }, [buffer, minimap, pending, layerVisible, view, size, preview, color, ghost, outside])

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.ctrlKey || event.metaKey || event.altKey || isTyping(event.target)) return
      if (event.key === ' ') {
        event.preventDefault()
        setSpace(true)
      } else if (event.key === '+' || event.key === '=') zoomIn()
      else if (event.key === '-') zoomOut()
      else if (event.key === '0') reset()
    }
    const onKeyUp = (event: KeyboardEvent) => {
      if (event.key === ' ') setSpace(false)
    }
    window.addEventListener('keydown', onKeyDown)
    window.addEventListener('keyup', onKeyUp)
    return () => {
      window.removeEventListener('keydown', onKeyDown)
      window.removeEventListener('keyup', onKeyUp)
    }
  }, [zoomIn, zoomOut, reset])

  const pointAt = useCallback(
    (clientX: number, clientY: number): Point | null => {
      const rect = containerRef.current?.getBoundingClientRect()
      if (!rect) return null
      return {
        x: Math.floor((clientX - rect.left - view.x) / view.zoom),
        y: Math.floor((clientY - rect.top - view.y) / view.zoom),
      }
    },
    [view],
  )

  const onPointerDown = (event: PointerEvent<HTMLDivElement>) => {
    if (event.button === 1 || ((space || tool === 'pan') && event.button === 0)) {
      event.preventDefault()
      event.currentTarget.setPointerCapture(event.pointerId)
      gestureRef.current = { kind: 'pan', startX: event.clientX, startY: event.clientY, view }
      setPanning(true)
      return
    }
    if (event.button !== 0) return
    const point = pointAt(event.clientX, event.clientY)
    if (!point) return
    event.currentTarget.setPointerCapture(event.pointerId)
    if (tool === 'pencil') {
      gestureRef.current = { kind: 'stroke', last: point }
      onStroke([point])
    } else if (isShape(tool)) {
      gestureRef.current = { kind: 'shape', shape: tool, start: point }
      setPreview(SHAPES[tool](point, point))
    } else if (tool === 'eyedropper' && inCanvas(point.x, point.y)) {
      onPick(point)
    } else if (tool === 'image') {
      onCanvas(point)
    }
  }

  const onPointerMove = (event: PointerEvent<HTMLDivElement>) => {
    const point = pointAt(event.clientX, event.clientY)
    onHover(point && inCanvas(point.x, point.y) ? point : null)
    const gesture = gestureRef.current
    if (!gesture || !point) return
    if (gesture.kind === 'pan') {
      const dx = event.clientX - gesture.startX
      const dy = event.clientY - gesture.startY
      setView(clampView({ zoom: gesture.view.zoom, x: gesture.view.x + dx, y: gesture.view.y + dy }, size))
    } else if (gesture.kind === 'stroke') {
      if (point.x === gesture.last.x && point.y === gesture.last.y) return
      onStroke(linePixels(gesture.last, point).slice(1))
      gesture.last = point
    } else {
      setPreview(SHAPES[gesture.shape](gesture.start, point))
    }
  }

  const onPointerUp = (event: PointerEvent<HTMLDivElement>) => {
    const gesture = gestureRef.current
    gestureRef.current = null
    setPanning(false)
    if (gesture?.kind !== 'shape') return
    setPreview(null)
    const point = pointAt(event.clientX, event.clientY) ?? gesture.start
    onShape(SHAPES[gesture.shape](gesture.start, point))
  }

  const onPointerCancel = () => {
    gestureRef.current = null
    setPanning(false)
    setPreview(null)
  }

  const onWheel = (event: WheelEvent<HTMLDivElement>) => {
    const rect = containerRef.current?.getBoundingClientRect()
    if (!rect) return
    zoomAt(view.zoom * (event.deltaY < 0 ? ZOOM_STEP : 1 / ZOOM_STEP), event.clientX - rect.left, event.clientY - rect.top)
  }

  const cursor = panning ? 'cursor-grabbing' : space || tool === 'pan' ? 'cursor-grab' : 'cursor-crosshair'

  return (
    <div
      ref={containerRef}
      className={`absolute inset-0 ${cursor} touch-none select-none overflow-hidden bg-bg-tertiary`}
      onPointerDown={onPointerDown}
      onPointerMove={onPointerMove}
      onPointerUp={onPointerUp}
      onPointerCancel={onPointerCancel}
      onPointerLeave={() => onHover(null)}
      onWheel={onWheel}
    >
      <canvas ref={canvasRef} className="absolute inset-0 [image-rendering:pixelated]" />
      <Pings
        activity={activity}
        canvas={(tx, ty) => {
          const center = tileCenter(tx, ty)
          const left = view.x + center.x * view.zoom
          const top = view.y + center.y * view.zoom
          return left < 0 || top < 0 || left > size.width || top > size.height ? null : { left, top }
        }}
      />
      {highlight?.tiles.map(([tx, ty]) => (
        <div
          key={`${tx},${ty}`}
          className="tile-highlight pointer-events-none absolute"
          style={{ left: view.x + tx * TILE_SIZE * view.zoom, top: view.y + ty * TILE_SIZE * view.zoom, width: TILE_SIZE * view.zoom, height: TILE_SIZE * view.zoom }}
        />
      ))}
      <div
        className="absolute -translate-x-1/2 -translate-y-1/2"
        style={{ left: view.x + (CANVAS_SIZE * view.zoom) / 2, top: view.y + CANVAS_SIZE * view.zoom + FRAME / 2 }}
        onPointerDown={(event) => event.stopPropagation()}
      >
        <GoldPlate />
      </div>
    </div>
  )
}

function overview(minimap: Minimap, ref: { current: { canvas: HTMLCanvasElement; stale: boolean } | null }): HTMLCanvasElement {
  if (!ref.current) {
    const canvas = document.createElement('canvas')
    canvas.width = MINIMAP_SIZE
    canvas.height = MINIMAP_SIZE
    ref.current = { canvas, stale: true }
  }
  if (ref.current.stale) {
    const context = ref.current.canvas.getContext('2d')
    if (!context) throw new Error('2d canvas context unavailable')
    context.putImageData(new ImageData(minimap.averaged, MINIMAP_SIZE, MINIMAP_SIZE), 0, 0)
    ref.current.stale = false
  }
  return ref.current.canvas
}

function mip(chain: HTMLCanvasElement[], level: number): HTMLCanvasElement {
  while (chain.length <= level) {
    const source = chain[chain.length - 1]
    const half = document.createElement('canvas')
    half.width = source.width / 2
    half.height = source.height / 2
    const context = half.getContext('2d')
    if (!context) throw new Error('2d canvas context unavailable')
    context.imageSmoothingEnabled = true
    context.drawImage(source, 0, 0, half.width, half.height)
    chain.push(half)
  }
  return chain[level]
}

function tileBitmap(tile: Tile): HTMLCanvasElement {
  const bitmap = document.createElement('canvas')
  bitmap.width = TILE_SIZE
  bitmap.height = TILE_SIZE
  const context = bitmap.getContext('2d')
  if (!context) throw new Error('2d canvas context unavailable')
  const image = context.createImageData(TILE_SIZE, TILE_SIZE)
  for (let i = 0; i < tile.bytes.length; i++) {
    const rgb = PALETTE[tile.bytes[i]]
    image.data[i * 4] = (rgb >> 16) & 0xff
    image.data[i * 4 + 1] = (rgb >> 8) & 0xff
    image.data[i * 4 + 2] = rgb & 0xff
    image.data[i * 4 + 3] = 0xff
  }
  context.putImageData(image, 0, 0)
  return bitmap
}

export function clampView(view: View, size: { width: number; height: number }): View {
  const span = CANVAS_SIZE * view.zoom
  const clampAxis = (offset: number, extent: number) =>
    span <= extent ? (extent - span) / 2 : Math.min(EDGE_MARGIN, Math.max(extent - span - EDGE_MARGIN, offset))
  return { zoom: view.zoom, x: clampAxis(view.x, size.width), y: clampAxis(view.y, size.height) }
}
