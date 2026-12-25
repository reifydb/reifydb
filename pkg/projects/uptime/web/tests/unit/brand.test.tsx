// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, describe, expect, it, vi } from 'vitest'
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
    render(<Navbar />)
    expect(screen.getByRole('link', { name: 'reifydb uptime' })).toHaveAttribute('href', '/monitors')
  })

  it('a signed-in user can pick night in the user menu', async () => {
    // The switch sits in the menu because the bar has no room for it on a phone.
    render(<Navbar />)
    await userEvent.click(screen.getByRole('button', { expanded: false }))
    await userEvent.click(screen.getByRole('button', { name: 'night' }))
    expect(document.documentElement.dataset.theme).toBe('night')
    expect(screen.getByRole('menu')).toBeInTheDocument()
  })

  it('a public status page has the name and the switch', () => {
    // Its visitors have no account, so the user menu cannot help them.
    render(<PublicLayout>content</PublicLayout>)
    expect(screen.getByText('reifydb uptime')).toBeInTheDocument()
    expect(screen.getByRole('group', { name: 'Theme' })).toBeInTheDocument()
  })
})
