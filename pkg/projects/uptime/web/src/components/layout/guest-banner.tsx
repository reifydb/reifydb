// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { Link } from '@tanstack/react-router'
import { Button, NoticeBar } from '@reifydb/ui'
import { useMe } from '@/hooks/use-me'

export function GuestBanner(): ReactNode {
  const { data: me } = useMe()
  if (me?.guest !== true) return null
  return (
    <NoticeBar
      title="You are browsing as a guest"
      action={
        <Button asChild size="sm">
          <Link to="/register">Create account</Link>
        </Button>
      }
    >
      Create an account to keep your monitors.
    </NoticeBar>
  )
}
