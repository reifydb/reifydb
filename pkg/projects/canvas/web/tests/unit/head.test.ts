// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { existsSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'
import { loadConfigFromFile } from 'vite'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const html = readFileSync(path.join(ROOT, 'index.html'), 'utf8')
const icons = JSON.parse(readFileSync(path.join(ROOT, 'icons.json'), 'utf8')) as { file: string }[]

describe('page head', () => {
  it('sets the theme before the first paint', async () => {
    // Without the plugin night users see a bright flash on every load.
    const loaded = await loadConfigFromFile({ command: 'build', mode: 'production' }, path.join(ROOT, 'vite.config.ts'), ROOT)
    const names = (loaded?.config.plugins ?? []).flat().map((plugin) => (plugin as { name?: string } | null)?.name)
    expect(names).toContain('reifydb-theme-head')
  })

  it('every linked icon exists and is made by the icon list', () => {
    // An icon outside the list keeps the old picture when the bird changes.
    const linked = [...html.matchAll(/rel="icon"[^>]*href="\/assets\/([^"]+)"/g)].map((m) => m[1])
    expect(linked).toContain('favicon-32x32.png')
    expect(linked.filter((file) => !icons.some((icon) => icon.file === file))).toEqual([])
    expect(linked.filter((file) => !existsSync(path.join(ROOT, 'public/assets', file)))).toEqual([])
  })
})
