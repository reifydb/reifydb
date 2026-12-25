// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { Link, useLocation } from '@tanstack/react-router'
import { LinkProvider, type AppLinkProps } from '@reifydb/ui'

function RouterLink({ href, ...rest }: AppLinkProps) {
  return <Link to={href} activeOptions={{ exact: true }} {...rest} />
}

export function AppLinks({ children }: { children: ReactNode }): ReactNode {
  return (
    <LinkProvider link={RouterLink} path={useLocation().pathname}>
      {children}
    </LinkProvider>
  )
}
