// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useEffect, useRef } from "react";

export interface Dot {
  id: number;
  label: string;
}

export interface DotGridProps {
  dots: Dot[];
  className?: string;
}

const PITCH = 14;
const LIT_MS = 6000;
const MARKER = 11;
const CORNER = 6;
const SCATTER = 7919;

class Grid {
  private lit = new Map<number, number>();
  private seen = new Set<number>();
  private newest: Dot | null = null;
  private frame = 0;
  private width = 0;
  private height = 0;

  constructor(
    private canvas: HTMLCanvasElement,
    private context: CanvasRenderingContext2D,
    private still: boolean,
  ) {}

  resize() {
    const ratio = window.devicePixelRatio || 1;
    this.width = this.canvas.clientWidth;
    this.height = this.canvas.clientHeight;
    this.canvas.width = Math.round(this.width * ratio);
    this.canvas.height = Math.round(this.height * ratio);
    this.context.setTransform(ratio, 0, 0, ratio, 0, 0);
    this.repaint();
  }

  light(dots: Dot[]) {
    const fresh = dots.filter((dot) => !this.seen.has(dot.id));
    this.seen = new Set(dots.map((dot) => dot.id));
    if (fresh.length === 0) return;
    const now = performance.now();
    if (!this.still) fresh.forEach((dot) => this.lit.set(dot.id, now));
    this.newest = fresh[fresh.length - 1];
    this.repaint();
  }

  repaint = () => {
    if (this.frame === 0) this.frame = requestAnimationFrame(this.draw);
  };

  stop() {
    cancelAnimationFrame(this.frame);
    this.frame = 0;
  }

  private get columns() {
    return Math.floor(this.width / PITCH);
  }

  private get rows() {
    return Math.floor(this.height / PITCH);
  }

  private center(id: number): [number, number] {
    const cell = (id * SCATTER) % (this.columns * this.rows);
    return [(cell % this.columns) * PITCH + PITCH / 2, Math.floor(cell / this.columns) * PITCH + PITCH / 2];
  }

  private draw = (now: number) => {
    this.frame = 0;
    const { context, columns, rows } = this;
    context.clearRect(0, 0, this.width, this.height);
    if (columns === 0 || rows === 0) return;
    const style = getComputedStyle(this.canvas);
    context.fillStyle = style.color;
    context.globalAlpha = 0.16;
    for (let row = 0; row < rows; row++) {
      for (let column = 0; column < columns; column++) {
        context.fillRect(column * PITCH + PITCH / 2 - 1, row * PITCH + PITCH / 2 - 1, 2, 2);
      }
    }
    for (const [id, since] of this.lit) {
      const glow = 1 - (now - since) / LIT_MS;
      if (glow <= 0) {
        this.lit.delete(id);
        continue;
      }
      const [x, y] = this.center(id);
      context.globalAlpha = Math.min(1, glow);
      context.fillRect(x - 2, y - 2, 4, 4);
    }
    context.globalAlpha = 1;
    if (this.newest) this.drawMarker(this.newest, style);
    if (this.lit.size > 0) this.repaint();
  };

  private drawMarker(dot: Dot, style: CSSStyleDeclaration) {
    const { context } = this;
    const [x, y] = this.center(dot.id);
    context.strokeStyle = style.borderTopColor;
    context.lineWidth = 1.5;
    context.beginPath();
    for (const [dx, dy] of [[-1, -1], [1, -1], [-1, 1], [1, 1]]) {
      context.moveTo(x + dx * MARKER, y + dy * (MARKER - CORNER));
      context.lineTo(x + dx * MARKER, y + dy * MARKER);
      context.lineTo(x + dx * (MARKER - CORNER), y + dy * MARKER);
    }
    context.stroke();
    context.font = `11px ${style.fontFamily}`;
    const gap = MARKER + 6;
    const { width } = context.measureText(dot.label);
    context.fillText(dot.label, x + gap + width <= this.width ? x + gap : x - gap - width, y + 4);
  }
}

export function DotGrid({ dots, className = "" }: DotGridProps) {
  const canvas = useRef<HTMLCanvasElement | null>(null);
  const grid = useRef<Grid | null>(null);

  useEffect(() => {
    const element = canvas.current;
    const context = element?.getContext("2d");
    if (!element || !context) return;
    const system = window.matchMedia("(prefers-color-scheme: dark)");
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    const current = new Grid(element, context, still);
    grid.current = current;
    current.resize();
    const size = new ResizeObserver(() => current.resize());
    const forced = new MutationObserver(current.repaint);
    size.observe(element);
    forced.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    system.addEventListener("change", current.repaint);
    return () => {
      size.disconnect();
      forced.disconnect();
      system.removeEventListener("change", current.repaint);
      current.stop();
      grid.current = null;
    };
  }, []);

  useEffect(() => {
    grid.current?.light(dots);
  }, [dots]);

  return <canvas ref={canvas} aria-hidden="true" className={`pointer-events-none border-live font-mono text-text-primary ${className}`} />;
}
