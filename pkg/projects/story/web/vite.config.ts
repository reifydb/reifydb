// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import {defineConfig, type Plugin} from 'vite'
import fs from 'node:fs'
import path from 'node:path'

const data = process.env.STORY_DATA

function serveData(): Plugin {
    return {
        name: 'story-data',
        configureServer(server) {
            if (!data) throw new Error('STORY_DATA must point at a shard folder')
            const root = path.resolve(data)
            server.middlewares.use('/data', (req, res, next) => {
                const file = path.join(root, decodeURIComponent((req.url ?? '/').split('?')[0] ?? '/'))
                if (!file.startsWith(root) || !fs.existsSync(file) || !fs.statSync(file).isFile()) return next()
                res.setHeader('Content-Type', 'application/json')
                fs.createReadStream(file).pipe(res)
            })
        },
    }
}

export default defineConfig({
    plugins: [serveData()],
    base: '/',
    build: {outDir: 'dist'},
})
