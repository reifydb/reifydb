// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { TopBar } from '@reifydb/ui'

export function PublicLayout({ children }: { children: ReactNode }): ReactNode {
  return (
    <div className="min-h-screen bg-bg-primary">
      <TopBar size="app" width="narrow" brand={{ name: 'reifydb uptime' }} />
      <main className="mx-auto max-w-3xl px-4 py-8 sm:px-6 lg:px-8">{children}</main>
      <footer className="mx-auto max-w-3xl px-4 py-6 font-mono text-xs text-text-muted sm:px-6 lg:px-8">Powered by ReifyDB</footer>
    </div>
  )
}
