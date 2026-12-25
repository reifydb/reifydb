// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { Outlet } from '@tanstack/react-router'
import { Brand } from '@reifydb/ui'
import { MeProvider } from '@/hooks/use-me'
import { useSessionStore } from '@/hooks/use-session-store'

export function AuthLayout() {
  const store = useSessionStore()

  return (
    <MeProvider store={store}>
      <div className="min-h-screen bg-bg-primary flex items-center justify-center p-4">
        <div className="w-full max-w-sm">
          <div className="flex items-center justify-center mb-8">
            <Brand name="reifydb uptime" className="text-lg" />
          </div>
          <Outlet />
        </div>
      </div>
    </MeProvider>
  )
}
