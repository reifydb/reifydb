// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, describe, expect, it } from 'vitest'
import { BrandBar } from '@/components/brand-bar'

beforeEach(() => {
  delete document.documentElement.dataset.theme
  window.matchMedia = (media) => ({ matches: false, media, addEventListener() {}, removeEventListener() {} }) as unknown as MediaQueryList
})

describe('canvas brand', () => {
  it('the top bar names the app and leads home', () => {
    render(<BrandBar />)
    expect(screen.getByRole('link', { name: 'reifydb canvas' })).toHaveAttribute('href', '/')
  })

  it('a painter can pick night in the top bar', async () => {
    render(<BrandBar />)
    await userEvent.click(screen.getByRole('button', { name: 'Switch to night' }))
    expect(document.documentElement.dataset.theme).toBe('night')
  })

  it('the bar names the part of the app it is on', () => {
    render(<BrandBar tag="AGENTS" />)
    expect(screen.getByText('AGENTS')).toBeInTheDocument()
  })
})
