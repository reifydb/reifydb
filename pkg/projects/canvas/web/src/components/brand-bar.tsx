// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { TopBar } from '@reifydb/ui'

export function BrandBar({ tag }: { tag?: string }): ReactNode {
  return (
    <TopBar
      size="app"
      brand={{ name: 'reifydb canvas', href: '/' }}
      right={
        <>
          {tag && <span className="label text-text-muted">{tag}</span>}
          <span className="flex items-center gap-1.5 text-sm text-text-muted">
            Powered by
            <a href="https://reifydb.com" target="_blank" rel="noopener noreferrer" className="link">
              ReifyDB
            </a>
          </span>
        </>
      }
    />
  )
}
