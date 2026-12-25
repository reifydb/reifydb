// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react'
import { StatusDot as SharedDot, type StatusTone } from '@reifydb/ui'
import type { MonitorStatus } from '@/lib/types'

const TONES: Record<MonitorStatus, StatusTone> = {
  up: 'success',
  down: 'danger',
  degraded: 'warning',
  unknown: 'idle',
}

interface StatusDotProps {
  status: MonitorStatus
  silent?: boolean
}

export function StatusDot({ status, silent = false }: StatusDotProps): ReactNode {
  return <SharedDot tone={TONES[status]} label={silent ? undefined : status} pulse={status === 'down'} />
}
