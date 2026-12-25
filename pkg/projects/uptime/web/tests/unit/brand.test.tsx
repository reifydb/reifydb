// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { AppLinks } from '@/components/app-links'
import { StatusDot } from '@/components/status/status-dot'
import { Navbar } from '@/components/layout/navbar'
import { PublicLayout } from '@/components/layout/public-layout'

vi.mock('@tanstack/react-router', async () => ({
  ...(await import('../support/router-mock')).routerMock(),
  useLocation: () => ({ pathname: '/monitors' }),
}))
vi.mock('@/hooks/use-me', () => ({ useMe: () => ({ data: { id: '1', email: 'alice@example.com', guest: false } }) }))
vi.mock('@/hooks/use-sign-out', () => ({ useSignOut: () => vi.fn() }))

beforeEach(() => {
  delete document.documentElement.dataset.theme
  window.matchMedia = (media) => ({ matches: false, media, addEventListener() {}, removeEventListener() {} }) as unknown as MediaQueryList
})

describe('uptime brand', () => {
  it('the top bar names the app and leads home', () => {
    render(<AppLinks><Navbar /></AppLinks>)
    expect(screen.getByRole('link', { name: 'reifydb uptime' })).toHaveAttribute('href', '/monitors')
  })

  it('a signed-in user can pick night in the top bar, and sign out in the user menu', async () => {
    render(<AppLinks><Navbar /></AppLinks>)
    await userEvent.click(screen.getByRole('button', { name: 'Switch to night' }))
    expect(document.documentElement.dataset.theme).toBe('night')
    await userEvent.click(screen.getByRole('button', { name: 'alice@example.com' }))
    expect(screen.getByRole('menuitem', { name: 'Sign out' })).toBeInTheDocument()
  })

  it('a public status page has the name and the switch', () => {
    // Its visitors have no account, so the user menu cannot help them.
    render(<PublicLayout>content</PublicLayout>)
    expect(screen.queryByRole('link', { name: 'reifydb uptime' })).toBeNull()
    expect(screen.getByText('reifydb uptime')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^Switch to/ })).toBeInTheDocument()
  })

  it('a monitor that is down keeps moving, all others stand still', () => {
    // The movement is what makes a broken monitor stand out in a long list.
    const moving = (['up', 'down', 'degraded', 'unknown'] as const).filter((status) => {
      const { container, unmount } = render(<StatusDot status={status} />)
      const found = container.querySelector('.animate-pulse') !== null
      unmount()
      return found
    })
    expect(moving).toEqual(['down'])
  })
})
