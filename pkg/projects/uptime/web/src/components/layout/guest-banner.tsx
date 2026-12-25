// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { Link } from '@tanstack/react-router'
import { Button } from '@reifydb/ui'
import { useMe } from '@/hooks/use-me'

export function GuestBanner() {
  const { data: me } = useMe()
  if (me?.guest !== true) return null
  return (
    <div className="w-full border-b border-border-default bg-bg-tertiary">
      <div className="mx-auto flex max-w-6xl flex-wrap items-center justify-between gap-3 px-4 py-2.5 sm:px-6">
        <p className="font-mono text-xs uppercase tracking-[1.4px] text-text-primary">
          You are browsing as a guest
          <span className="hidden normal-case tracking-normal text-text-secondary sm:inline">
            {' '}
            &mdash; create an account to keep your monitors
          </span>
        </p>
        <Button asChild size="sm" variant="secondary">
          <Link to="/register">Create account</Link>
        </Button>
      </div>
    </div>
  )
}
