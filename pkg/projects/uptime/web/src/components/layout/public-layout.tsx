// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { type ReactNode } from 'react'
import { Brand, ThemeSwitch } from '@reifydb/ui'

export function PublicLayout({ children }: { children: ReactNode }) {
  return (
    <div className="min-h-screen bg-bg-primary">
      <header className="border-b border-border-default bg-bg-primary">
        <div className="mx-auto flex h-[60px] max-w-3xl items-center justify-between px-4">
          <Brand name="reifydb uptime" className="text-sm" />
          <ThemeSwitch />
        </div>
      </header>
      <main className="max-w-3xl mx-auto px-4 py-8">{children}</main>
      <footer className="max-w-3xl mx-auto px-4 py-6 font-mono text-xs text-text-muted">
        Powered by ReifyDB
      </footer>
    </div>
  )
}
