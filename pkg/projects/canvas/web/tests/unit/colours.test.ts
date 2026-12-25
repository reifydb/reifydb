// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const STYLES = path.resolve(ROOT, '../../../typescript/ui/src/styles')
const ARTWORK: string[] = ['src/frame.ts', 'src/gold-plate.css']

const files = new Map(
  ['index.html', ...readdirSync(path.join(ROOT, 'src'), { recursive: true }).map((file) => `src/${file}`)]
    .filter((file) => /\.(tsx?|css|html)$/.test(file))
    .map((file) => [file, readFileSync(path.join(ROOT, file), 'utf8')]),
)
const theme = readFileSync(path.join(STYLES, 'theme.css'), 'utf8')
const shared = ['theme.css', 'base.css', 'prism-theme.css'].map((file) => readFileSync(path.join(STYLES, file), 'utf8')).join('\n')
const colours = new Set([...theme.matchAll(/--color-([\w-]+):/g)].map((m) => m[1]))

const FAMILY = 'bg|text|border|on|state|status|primary|accent|code|rule|action|live|mark|white|black|gray|zinc|slate|neutral|stone|red|orange|amber|yellow|green|emerald|blue|indigo|violet|purple|pink'
const CLASS = new RegExp(`(?<![\\w-])(?:bg|text|border(?:-[trblxy])?|ring|decoration|fill|stroke|outline|divide|accent|from|via|to)-((?:${FAMILY})(?:-[a-z0-9]+)*)(?![\\w-])`, 'g')

describe('colours', () => {
  it('finds the source files', () => {
    // An empty list would make every check below pass.
    expect(files.size).toBeGreaterThan(20)
    expect(colours.size).toBeGreaterThan(10)
  })

  it('every colour class exists in the shared theme', () => {
    // A class without a rule silently loses its colour.
    const found = [...files].flatMap(([file, text]) => [...text.matchAll(CLASS)].filter((m) => !colours.has(m[1])).map((m) => `${file} ${m[0]}`))
    expect(found).toEqual([])
  })

  it('every css variable has a value', () => {
    // An unknown variable drops the whole rule, so a shadow or a colour just disappears.
    const own = [...files.values()].join('\n')
    const defined = new Set([...(shared + own).matchAll(/(--[\w-]+)['"]?\s*(?=[:{])/g)].map((m) => m[1]))
    const found = [...files].flatMap(([file, text]) => [...text.matchAll(/var\((--[\w-]+)/g)].filter((m) => !defined.has(m[1])).map((m) => `${file} ${m[1]}`))
    expect(found).toEqual([])
  })

  it('no page has a fixed colour', () => {
    // A fixed colour is right in one theme only; the artwork keeps its own.
    expect(ARTWORK.filter((file) => !files.has(file))).toEqual([])
    const found = [...files]
      .filter(([file]) => !ARTWORK.includes(file))
      .flatMap(([file, text]) => [...text.matchAll(/(?<![\w&/])#(?:[0-9a-f]{8}|[0-9a-f]{6}|[0-9a-f]{3,4})\b(?![\w-])|\brgba?\(/gi)].map((m) => `${file} ${m[0]}`))
    expect(found).toEqual([])
  })

  it('does not replace a shared colour', () => {
    // A local value wins over the shared one, so this app would stop following day and night.
    const found = [...files].filter(([file]) => file.endsWith('.css')).flatMap(([file, text]) => [...text.matchAll(/@theme\s*\{([^}]*)\}/g)].flatMap((m) => [...m[1].matchAll(/--color-[\w-]+/g)].map((c) => `${file} ${c[0]}`)))
    expect(found).toEqual([])
  })

  it('nothing fades or slides for decoration', () => {
    const found = [...files].flatMap(([file, text]) => [...text.matchAll(/\btransition(?:-[a-z[]|:|(?=[ '"`]))|\bactivity-in\b/g)].map((m) => `${file} ${m[0]}`))
    expect(found).toEqual([])
  })
})
