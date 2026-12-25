// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { Button, NoticeBar } from '@reifydb/ui'

export function GuestBanner({ onSignUp }: { onSignUp: () => void }): ReactNode {
  return (
    <NoticeBar title="You are browsing as a guest" action={<Button size="sm" onClick={onSignUp}>Log in</Button>}>
      Log in to paint.
    </NoticeBar>
  )
}
