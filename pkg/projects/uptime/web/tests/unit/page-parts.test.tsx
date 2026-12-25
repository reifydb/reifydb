// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

/// <reference types="vite/client" />
import { createMemoryHistory, createRootRoute, createRoute, createRouter, RouterProvider } from '@tanstack/react-router'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { Sidebar } from '@reifydb/ui'
import { AppLinks } from '@/components/app-links'

describe('AppLinks', () => {
  it('changes the page without a reload, and keeps every field it was given', async () => {
    // A link that drops fields loses the current mark and the short text for screen readers, with no error.
    const list = [{ label: 'A', href: '/a' }, { label: 'B', href: '/b', description: 'short' }]
    const root = createRootRoute({ component: () => <AppLinks><Sidebar label="List" items={list} /></AppLinks> })
    const pages = ['/a', '/b'].map((path) => createRoute({ getParentRoute: () => root, path }))
    render(<RouterProvider router={createRouter({ routeTree: root.addChildren(pages), history: createMemoryHistory({ initialEntries: ['/a'] }) }) as never} />)
    const b = await screen.findByRole('link', { name: 'B' })
    expect(b).toHaveAccessibleDescription('short')
    await userEvent.click(b)
    await waitFor(() => expect(screen.getByRole('link', { current: 'page' })).toHaveTextContent('B'))
  })
})

describe('own copies', () => {
  it('no page builds its own bar, menu or sidebar again', () => {
    // A second copy drifts from the shared one within weeks, which is how five different bars came to be.
    const files = import.meta.glob('/src/**/*.tsx', { query: '?raw', import: 'default', eager: true }) as Record<string, string>
    const own = Object.entries(files).filter(([, text]) => /<header|role="menu"|<aside|rounded-full bg-status/.test(text))
    expect(own.map(([name]) => name)).toEqual([])
  })
})
