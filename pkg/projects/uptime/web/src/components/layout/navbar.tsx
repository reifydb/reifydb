// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { useLocation } from '@tanstack/react-router'
import { LogIn, LogOut, UserPlus } from 'lucide-react'
import { Menu, MenuItem, TopBar } from '@reifydb/ui'
import { useMe } from '@/hooks/use-me'
import { useSignOut } from '@/hooks/use-sign-out'

function AccountMenu() {
  const { data: me } = useMe()
  const signOut = useSignOut()

  const guest = me?.guest === true
  const email = me?.email ?? ''
  const label = guest ? 'Guest session' : email || 'Signed in'
  const initial = guest ? 'G' : email.trim().charAt(0) || '?'

  const avatar = (
    <span
      title={label}
      className="flex size-8 items-center justify-center rounded-sm border border-border-default bg-bg-tertiary font-bold uppercase text-text-primary"
    >
      {initial}
    </span>
  )

  return (
    <Menu label={label} trigger={avatar} align="right">
      <p className="truncate border-b border-border-default px-3 py-2 font-mono text-xs text-text-muted">{label}</p>
      {guest ? (
        <>
          <MenuItem href="/register" icon={<UserPlus className="h-4 w-4" />}>
            Create account
          </MenuItem>
          <MenuItem href="/login" icon={<LogIn className="h-4 w-4" />}>
            Sign in
          </MenuItem>
        </>
      ) : (
        <MenuItem onSelect={() => void signOut()} icon={<LogOut className="h-4 w-4" />}>
          Sign out
        </MenuItem>
      )}
    </Menu>
  )
}

export function Navbar({ children }: { children?: ReactNode }): ReactNode {
  const { pathname } = useLocation()
  const links = [
    { label: 'Monitors', href: '/monitors', current: pathname === '/' || undefined },
    { label: 'Probes', href: '/probes' },
    { label: 'Status Pages', href: '/status-pages' },
  ]
  return (
    <TopBar size="app" width="wide" brand={{ name: 'reifydb uptime', href: '/monitors' }} links={links} account={<AccountMenu />}>
      {children}
    </TopBar>
  )
}
