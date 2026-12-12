// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

export type Call = [to: string, line: number, col: number, len: number]
export type Fn = [
    id: string,
    name: string,
    owner: string | null,
    kind: 0 | 1 | 2,
    first: number,
    last: number,
    isTest: 0 | 1,
    calls: Call[],
    impls: string[] | 0,
    trait: string | 0,
]
export type Shard = [file: string, text: string, fns: Fn[]]
export type Name = [id: string, kind: 0 | 1 | 2, isTest: 0 | 1, file: string]
export type Manifest = {commit: string, files: Record<string, string>}

export type Loaded = {fn: Fn, file: string, lines: string[]}

const base = '/data'

async function json<T>(url: string): Promise<T> {
    const res = await fetch(url)
    if (!res.ok) throw new Error(`fetch ${url}: ${res.status}`)
    return await res.json() as T
}

export function createData() {
    let manifest: Promise<Manifest> | null = null
    let names: Promise<Map<string, Name>> | null = null
    const shards = new Map<string, Promise<Shard>>()

    const getManifest = () => manifest ??= json<Manifest>(`${base}/manifest.json`)
    const getNames = () => names ??= json<Name[]>(`${base}/names.json`).then(rows => new Map(rows.map(r => [r[0], r])))

    async function shard(file: string): Promise<Shard> {
        const m = await getManifest()
        const hash = m.files[file]
        if (!hash) throw new Error(`no shard for ${file}`)
        let s = shards.get(hash)
        if (!s) {
            s = json<Shard>(`${base}/shards/${hash}.json`)
            shards.set(hash, s)
        }
        return s
    }

    const callerFiles = new Map<string, Promise<Record<string, [string, number][]>>>()

    async function callers(id: string): Promise<{from: string, line: number, isTest: boolean}[]> {
        const ns = await getNames()
        const name = ns.get(id)
        if (!name) throw new Error(`unknown fn ${id}`)
        const m = await getManifest()
        let f = callerFiles.get(name[3])
        if (!f) {
            f = json<Record<string, [string, number][]>>(`${base}/callers/${m.commit}/${name[3]}.json`)
            callerFiles.set(name[3], f)
        }
        const seen = new Set<string>()
        const out: {from: string, line: number, isTest: boolean}[] = []
        for (const [from, line] of (await f)[id] ?? []) {
            if (seen.has(from)) continue
            seen.add(from)
            out.push({from, line, isTest: ns.get(from)?.[2] === 1})
        }
        return out
    }

    async function fn(id: string): Promise<Loaded> {
        const name = (await getNames()).get(id)
        if (!name) throw new Error(`unknown fn ${id}`)
        const [file, text, fns] = await shard(name[3])
        const found = fns.find(f => f[0] === id)
        if (!found) throw new Error(`fn ${id} missing from shard of ${file}`)
        return {fn: found, file, lines: text.split('\n')}
    }

    return {fn, callers}
}

export type Data = ReturnType<typeof createData>
