// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import '@testing-library/jest-dom/vitest'

if (typeof window !== 'undefined') {
  window.matchMedia = (media) =>
    ({ matches: false, media, addEventListener() {}, removeEventListener() {} }) as unknown as MediaQueryList
}
