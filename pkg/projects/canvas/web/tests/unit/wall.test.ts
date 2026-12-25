// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

const css = readFileSync(path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../src/index.css'), 'utf8')
const wall = css.match(/\.wall\s*\{([^}]*)\}/)![1]
const THEMES = ['day', 'night'] as const
const HUES = Array.from({ length: 36 }, (_, i) => i * 10)

interface Tone {
  light: number
  factor: number
  max: number
}

function tones(name: string): Record<(typeof THEMES)[number], Tone> {
  const rule = wall.match(new RegExp(`--color-${name}: light-dark\\((.*)\\);`))?.[1] ?? ''
  const found = [...rule.matchAll(/oklch\(([\d.]+) min\(calc\(var\(--wall-chroma\) \* ([\d.]+)\), ([\d.]+)\) var\(--wall-hue\)\)/g)]
  if (found.length !== 2) throw new Error(`${name} needs a day and a night value on the wall`)
  const [day, night] = found.map((m) => ({ light: Number(m[1]), factor: Number(m[2]), max: Number(m[3]) }))
  return { day, night }
}

function luminance({ light, factor, max }: Tone, wallChroma: number, hue: number): number {
  const chroma = Math.min(wallChroma * factor, max)
  const a = chroma * Math.cos((hue * Math.PI) / 180)
  const b = chroma * Math.sin((hue * Math.PI) / 180)
  const l = (light + 0.3963377774 * a + 0.2158037573 * b) ** 3
  const m = (light - 0.1055613458 * a - 0.0638541728 * b) ** 3
  const s = (light - 0.0894841775 * a - 1.291485548 * b) ** 3
  const rgb = [4.0767416621 * l - 3.3077115913 * m + 0.2309699292 * s, -1.2684380046 * l + 2.6097574011 * m - 0.3413193965 * s, -0.0041960863 * l - 0.7034186147 * m + 1.707614701 * s]
  return rgb.reduce((sum, c, i) => sum + Math.min(1, Math.max(0, c)) * [0.2126, 0.7152, 0.0722][i], 0)
}

describe('the wall behind the painting', () => {
  it.each(THEMES.flatMap((theme) => ['text-primary', 'text-muted'].map((text) => [theme, text] as const)))('%s: %s is readable whatever the painting looks like', (theme, text) => {
    // The painting picks the wall colour, so one bad hue would make the text unreadable for everyone.
    const ground = tones('bg-primary')[theme]
    const ink = tones(text)[theme]
    for (const chroma of [0, 0.1, 0.4]) {
      for (const hue of HUES) {
        const [hi, lo] = [luminance(ground, chroma, hue), luminance(ink, chroma, hue)].sort((x, y) => y - x)
        expect((hi + 0.05) / (lo + 0.05), `hue ${hue}, chroma ${chroma}`).toBeGreaterThanOrEqual(4.5)
      }
    }
  })

  it('is light by day and dark by night', () => {
    const ground = tones('bg-primary')
    expect(ground.day.light).toBeGreaterThan(0.8)
    expect(ground.night.light).toBeLessThan(0.35)
  })
})
