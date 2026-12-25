// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useNavigate } from '@tanstack/react-router'
import { useCreateMonitor } from '@/hooks/use-monitors'
import { errorMessage, rethrowUnrecorded } from '@/lib/errors'
import type { MonitorInput } from '@/lib/types'
import { MonitorForm } from './monitor-form.tsx'
import { SectionHeader } from '@reifydb/ui'

export function MonitorNewPage() {
  const navigate = useNavigate()
  const { create, isPending, error } = useCreateMonitor()

  function onSubmit(input: MonitorInput) {
    void create(input).then(
      (id) => navigate({ to: '/monitors/$monitorId', params: { monitorId: id } }),
      rethrowUnrecorded,
    )
  }

  return (
    <div className="space-y-6">
      <SectionHeader size="app" title="New monitor" />
      <MonitorForm
        submitting={isPending}
        submitError={error == null ? null : errorMessage(error)}
        onSubmit={onSubmit}
      />
    </div>
  )
}
